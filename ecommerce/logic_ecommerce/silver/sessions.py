from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, monotonically_increasing_id

from ecommerce.common_functions.config_utils import get_config, set_logger
from ecommerce.common_functions.delta_utils import create_table, optimize_vacuum_table
from ecommerce.logic_ecommerce.silver.users import normalize_user_id


def prepare_sessions_data(sessions: DataFrame) -> DataFrame:
    """Standardizes browsing sessions and formats natural user foreign keys.
    Args:
        sessions: Raw bronze sessions DataFrame.
    Returns:
        Silver sessions DataFrame with session surrogate keys and CUST-prefixed USER_ID.
    """

    sessions_selected = sessions.select(
        monotonically_increasing_id().alias("SESSION_SURROGATE_KEY"),
        col("SESSION_ID").alias("SESSION_ID"),
        col("SESSION_START").alias("SESSION_START"),
        col("SESSION_END").alias("SESSION_END"),
        col("DEVICE_TYPE").alias("DEVICE_TYPE"),
        col("BROWSER").alias("BROWSER"),
        col("TRAFFIC_SOURCE").alias("TRAFFIC_SOURCE"),
        normalize_user_id(col("USER_ID")).alias("USER_ID"),
    )

    return sessions_selected


def entry_point_sessions(spark: SparkSession, env: str, log_level: int) -> None:
    """Runs the silver sessions ETL pipeline and writes the target Delta table.
    Args:
        spark: Active SparkSession instance.
        env: Target deployment environment (for example dev or prod).
        log_level: Logging threshold level.
    """
    logger = set_logger(log_level)
    logger.info("Running entry_point for silver sessions table.")

    config = get_config(env=env, layer="silver", config_filename="sessions.json")[0]
    table_name_uc = config["table_name_uc"]
    partition_key = config["partition_key"]

    sessions = spark.read.table(f"databricks_{env}_domain.ecommerce_bronze.sessions")

    sessions_silver = prepare_sessions_data(sessions=sessions)

    create_table(
        source_data=sessions_silver,
        table_name_uc=table_name_uc,
        partition_key=partition_key,
    )

    optimize_vacuum_table(spark=spark, table_name_uc=table_name_uc)
