import pandas as pd
from pandas import read_excel as pd_read_excel
import io
from typing import Any
from datetime import date, datetime, timezone

from azure.storage.blob import BlobServiceClient

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
    DateType,
    TimestampType,
)

from ecommerce.common_functions.config_utils import get_config, set_logger
from ecommerce.common_functions.delta_utils import (
    create_table,
    optimize_vacuum_table,
)

from pyspark.sql.functions import lit


def add_ingestion_timestamp_column(df: DataFrame) -> DataFrame:
    """Appends a UTC INGESTED_AT timestamp column to the DataFrame.
    Args:
        df: Input DataFrame to stamp with the ingestion time.
    Returns:
        DataFrame with the INGESTED_AT column added.
    """
    return df.withColumn("INGESTED_AT", lit(datetime.now(tz=timezone.utc)))


def read_csv_file(spark: SparkSession, schema: StructType, path: str) -> DataFrame:
    """Reads a comma-separated CSV file into a DataFrame using the given schema.

    Args:
        spark: Active SparkSession used to read the file.
        schema: PySpark StructType schema applied to the CSV data.
        path: File path or cloud URI of the CSV file.

    Returns:
        DataFrame containing the loaded CSV data.
    """
    return (
        spark.read.format("csv")
        .option("header", "true")
        .option("sep", ",")
        .schema(schema)
        .load(path)
    )


def read_json_file(spark: SparkSession, schema: StructType, path: str) -> DataFrame:
    """Reads a multiline JSON file into a DataFrame using the given schema.

    Args:
        spark: Active SparkSession used to read the file.
        schema: PySpark StructType schema applied to the JSON data.
        path: File path or cloud URI of the JSON file.

    Returns:
        DataFrame containing the loaded JSON data.
    """
    return (
        spark.read.format("json").option("multiline", "true").schema(schema).load(path)
    )


def read_parquet_file(spark: SparkSession, schema: StructType, path: str) -> DataFrame:
    """Reads a Parquet file into a DataFrame using the given schema.

    Args:
        spark: Active SparkSession used to read the file.
        schema: PySpark StructType schema applied to the Parquet data.
        path: File path or cloud URI of the Parquet file.

    Returns:
        DataFrame containing the loaded Parquet data.
    """
    return spark.read.format("parquet").schema(schema).load(path)


def read_excel_file(
    spark: SparkSession,
    dbutils: Any,
    schema: StructType,
    excel_properties: dict,
) -> DataFrame:
    """Downloads an Excel blob from Azure Blob Storage and converts it to a DataFrame.

    Values are converted to native Python types (datetime, date, int, float, str,
    None) per the target schema before being handed to Spark, so Spark never
    receives pandas-specific objects such as pandas.Timestamp, NaT or NaN.

    Args:
        spark: Active SparkSession used to create the DataFrame.
        dbutils: Databricks utility object used to retrieve the storage account access key.
        schema: PySpark StructType schema applied to the Excel data.
        excel_properties: Dictionary containing storage account, container, and blob details.

    Returns:
        DataFrame containing the parsed Excel data.
    """

    STORAGE_ACCOUNT_NAME = excel_properties["STORAGE_ACCOUNT_NAME"]
    ACCESS_KEY = dbutils.secrets.get(scope="secret-keys", key="storageaccountaccesskey")
    CONTAINER_NAME = excel_properties["CONTAINER_NAME"]
    BLOB_NAME = excel_properties["BLOB_NAME"]

    CONNECTION_STRING = (
        f"DefaultEndpointsProtocol=https;"
        f"AccountName={STORAGE_ACCOUNT_NAME};"
        f"AccountKey={ACCESS_KEY};"
        f"EndpointSuffix=core.windows.net"
    )

    blob_service_client = BlobServiceClient.from_connection_string(CONNECTION_STRING)
    blob_client = blob_service_client.get_blob_client(
        container=CONTAINER_NAME, blob=BLOB_NAME
    )
    stream = io.BytesIO(blob_client.download_blob().readall())

    string_cols = {
        field.name: str
        for field in schema.fields
        if isinstance(field.dataType, StringType)
    }

    df = pd_read_excel(stream, dtype=string_cols)

    # NaN / NaT / pd.NA -> None, as plain Python objects
    df = df.astype(object).where(df.notna(), None)
    records = df.to_dict(orient="records")

    def _convert(value: Any, data_type: Any) -> Any:
        if value is None:
            return None
        if isinstance(data_type, TimestampType):
            if isinstance(value, pd.Timestamp):
                return value.to_pydatetime()
            if isinstance(value, datetime):
                return value
            return pd.to_datetime(value).to_pydatetime()
        if isinstance(data_type, DateType):
            if isinstance(value, datetime):  # also covers pd.Timestamp
                return value.date()
            if isinstance(value, date):
                return value
            return pd.to_datetime(value).date()
        if isinstance(data_type, IntegerType):
            return int(value)
        if isinstance(data_type, DoubleType):
            return float(value)
        return value

    rows = [
        tuple(_convert(rec.get(f.name), f.dataType) for f in schema.fields)
        for rec in records
    ]

    prev_arrow = spark.conf.get("spark.sql.execution.arrow.pyspark.enabled", "false")
    spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "false")
    try:
        return spark.createDataFrame(data=rows, schema=schema)
    finally:
        spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", prev_arrow)


def read_file(
    spark: SparkSession,
    dbutils: Any,
    file_cloud_loc: str,
    schema: list[dict[str, Any]] | dict,
    file_format: str,
    excel_properties: dict | None = None,
) -> DataFrame:
    """Reads a source file in a supported format and renames columns to target names.

    Args:
        spark: Active SparkSession used to read the data.
        dbutils: Databricks utility object required when reading Excel files from blob storage.
        file_cloud_loc: Cloud storage path of the source file.
        schema: Column mapping definitions specifying source column names, target column names, and target data types.
        file_format: Input file format such as csv, json, parquet, or excel.
        excel_properties: Optional dictionary with Azure Blob Storage settings required for excel format.

    Returns:
        DataFrame with columns renamed according to the schema mapping.

    Raises:
        ValueError: If a target data type or file format is invalid, or if excel_properties is missing for excel files.
    """
    final_schema = StructType()
    for struct in schema:
        if struct["target_datatype"] == "string":
            target_datatype = StringType()
        elif struct["target_datatype"] == "integer":
            target_datatype = IntegerType()
        elif struct["target_datatype"] == "double":
            target_datatype = DoubleType()
        elif struct["target_datatype"] == "date":
            target_datatype = DateType()
        elif struct["target_datatype"] == "timestamp":
            target_datatype = TimestampType()
        else:
            raise ValueError(
                f"Invalid target_datatype specified: {struct['target_datatype']}"
            )
        final_schema.add(StructField(struct["source_col_name"], target_datatype, True))

    if file_format == "csv":
        df = read_csv_file(spark=spark, schema=final_schema, path=file_cloud_loc)
    elif file_format == "json":
        df = read_json_file(spark=spark, schema=final_schema, path=file_cloud_loc)
    elif file_format == "parquet":
        df = read_parquet_file(spark=spark, schema=final_schema, path=file_cloud_loc)
    elif file_format == "excel":
        if not excel_properties:
            raise ValueError(
                f"Properties needed for reading excel files are not specified."
            )

        df = read_excel_file(
            spark=spark,
            dbutils=dbutils,
            schema=final_schema,
            excel_properties=excel_properties,
        )
    else:
        raise ValueError(f"Invalid file format specified: {file_format}")

    for struct in schema:
        df = df.withColumnRenamed(struct["source_col_name"], struct["target_col_name"])

    return df


def entry_point_file_ingestion(
    spark: SparkSession, dbutils: Any, env: str, layer: str, config_filename: str
) -> None:
    """Ingests configured source files into Delta tables and runs table maintenance.

    Args:
        spark: Active SparkSession used for reading, writing, and maintaining tables.
        dbutils: Databricks utility object passed to file readers when needed.
        env: Target deployment environment name.
        layer: Data lakehouse layer name.
        config_filename: Name of the configuration file defining tables to ingest.

    Returns:
        None.
    """
    logger = set_logger()

    env = env.lower()
    layer = layer.lower()
    config_filename = config_filename.lower()

    config_list = get_config(env=env, layer=layer, config_filename=config_filename)

    for config_set in config_list:
        table_name_uc = config_set["table_name_uc"]
        logger.info(f"Ingestion of {layer} table: {table_name_uc}")

        file_cloud_loc = config_set["file_cloud_loc"]
        # Path if we would like to create an external table
        # table_cloud_loc = config_set["table_cloud_loc"]
        partition_key = config_set["partition_key"]
        file_format = config_set["file_format"]
        excel_properties = None
        filename = config_set["filename"]
        if file_format == "excel":
            excel_properties = config_set["excel_properties"]

        df = read_file(
            spark=spark,
            dbutils=dbutils,
            file_cloud_loc=file_cloud_loc,
            schema=config_set["schema"],
            file_format=file_format,
            excel_properties=excel_properties,
        )

        df = add_ingestion_timestamp_column(df)

        df = df.withColumn("INGESTION_FILENAME", lit(filename))

        create_table(
            source_data=df,
            table_name_uc=table_name_uc,
            partition_key=partition_key,
        )

        optimize_vacuum_table(spark=spark, table_name_uc=table_name_uc)
