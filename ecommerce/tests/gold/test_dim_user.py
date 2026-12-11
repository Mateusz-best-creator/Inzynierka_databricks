from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from ecommerce.logic_ecommerce.gold.dim_user import prepare_dim_user_data

USERS_SCHEMA = StructType(
    [
        StructField("USER_SURROGATE_KEY", IntegerType(), True),
        StructField("USER_ID", StringType(), True),
        StructField("FIRST_NAME", StringType(), True),
        StructField("LAST_NAME", StringType(), True),
        StructField("EMAIL", StringType(), True),
        StructField("PHONE", StringType(), True),
        StructField("BIRTH_DATE", StringType(), True),
        StructField("GENDER", StringType(), True),
        StructField("STATUS", StringType(), True),
        StructField("CREATED_AT", StringType(), True),
        StructField("VALID_FROM", StringType(), True),
        StructField("VALID_TO", StringType(), True),
    ]
)

EXPECTED_COLUMNS = [
    "USER_SURROGATE_KEY",
    "USER_ID",
    "FIRST_NAME",
    "LAST_NAME",
    "EMAIL",
    "PHONE",
    "BIRTH_DATE",
    "AGE_GROUP",
    "GENDER",
    "STATUS",
    "CREATED_AT",
    "VALID_FROM",
    "VALID_TO",
    "SCD_RECORD_STATUS",
]


def test_prepare_dim_user_schema_and_empty_input(spark: SparkSession) -> None:
    """Checks dim_user output schema and empty input handling.
    Args:
        spark: Active SparkSession fixture.
    """
    empty_df = spark.createDataFrame([], schema=USERS_SCHEMA)

    result_df = prepare_dim_user_data(silver_users=empty_df)

    assert result_df.columns == EXPECTED_COLUMNS
    assert result_df.count() == 0


def test_prepare_dim_user_age_groups_and_scd_status(spark: SparkSession) -> None:
    """Checks age group derivation from birth dates and SCD2 record status flags.
    Args:
        spark: Active SparkSession fixture.
    """
    users_df = spark.createDataFrame(
        [
            (
                1,
                "CUST-0000000001",
                "A",
                "B",
                "a@b",
                "123",
                "2005-01-01",
                "M",
                "Active",
                "2025-01-01",
                "2025-01-01",
                None,
            ),
            (
                2,
                "CUST-0000000002",
                "C",
                "D",
                "c@d",
                "456",
                "1995-01-01",
                "F",
                "Active",
                "2025-01-01",
                "2025-01-01",
                "2025-02-01",
            ),
            (
                3,
                "CUST-0000000003",
                "E",
                "F",
                "e@f",
                "789",
                "1985-01-01",
                "M",
                "Active",
                "2025-01-01",
                "2025-01-01",
                None,
            ),
            (
                4,
                "CUST-0000000004",
                "G",
                "H",
                "g@h",
                "000",
                "1960-01-01",
                "F",
                "Active",
                "2025-01-01",
                "2025-01-01",
                None,
            ),
            (
                5,
                "CUST-0000000005",
                "I",
                "J",
                "i@j",
                "111",
                None,
                "M",
                "Active",
                "2025-01-01",
                "2025-01-01",
                None,
            ),
        ],
        schema=USERS_SCHEMA,
    )

    result_df = prepare_dim_user_data(silver_users=users_df)
    rows = {r["USER_ID"]: r for r in result_df.collect()}

    assert len(rows) == 5
    assert rows["CUST-0000000001"]["SCD_RECORD_STATUS"] == "Current"
    assert rows["CUST-0000000002"]["SCD_RECORD_STATUS"] == "Historical"

    assert rows["CUST-0000000001"]["AGE_GROUP"] == "18-24"
    assert rows["CUST-0000000002"]["AGE_GROUP"] == "25-34"
    assert rows["CUST-0000000003"]["AGE_GROUP"] == "35-49"
    assert rows["CUST-0000000004"]["AGE_GROUP"] == "50+"
    assert rows["CUST-0000000005"]["AGE_GROUP"] == "Unknown"
