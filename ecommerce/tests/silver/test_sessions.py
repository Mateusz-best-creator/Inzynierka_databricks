from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType

from ecommerce.logic_ecommerce.silver.sessions import prepare_sessions_data

SESSIONS_SCHEMA = StructType(
    [
        StructField("session_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("session_start", StringType(), True),
        StructField("session_end", StringType(), True),
        StructField("channel", StringType(), True),
        StructField("device_type", StringType(), True),
        StructField("browser", StringType(), True),
        StructField("traffic_source", StringType(), True),
    ]
)

EXPECTED_COLUMNS = [
    "SESSION_SURROGATE_KEY",
    "SESSION_ID",
    "SESSION_START",
    "SESSION_END",
    "DEVICE_TYPE",
    "BROWSER",
    "TRAFFIC_SOURCE",
    "USER_ID",
]


def test_prepare_sessions_schema_and_empty_input(spark: SparkSession) -> None:
    """Checks silver sessions output schema and empty input handling.
    Args:
        spark: Active SparkSession fixture.
    """
    empty_sessions = spark.createDataFrame([], schema=SESSIONS_SCHEMA)

    result_df = prepare_sessions_data(sessions=empty_sessions)

    assert result_df.columns == EXPECTED_COLUMNS
    assert result_df.count() == 0


def test_prepare_sessions_user_id_normalization(spark: SparkSession) -> None:
    """Checks session column mapping and CUST-prefixed natural USER_ID normalization.
    Args:
        spark: Active SparkSession fixture.
    """
    sessions_df = spark.createDataFrame(
        [
            (
                "SESS-10",
                "0000000010",
                "2025-03-10 12:00:00",
                "2025-03-10 12:15:00",
                "MOBILE",
                "iOS",
                "Safari",
                "Paid",
            ),
            (
                "SESS-11",
                "11.0",
                "2025-03-11 14:00:00",
                "2025-03-11 14:45:00",
                "WEB",
                "Desktop",
                "Firefox",
                "Organic",
            ),
        ],
        schema=SESSIONS_SCHEMA,
    )

    result_df = prepare_sessions_data(sessions=sessions_df)
    rows = {row["SESSION_ID"]: row for row in result_df.collect()}

    assert len(rows) == 2
    assert rows["SESS-10"]["USER_ID"] == "CUST-0000000010"
    assert rows["SESS-10"]["DEVICE_TYPE"] == "iOS"
    assert rows["SESS-11"]["USER_ID"] == "CUST-0000000011"
    assert rows["SESS-11"]["DEVICE_TYPE"] == "Desktop"


def test_prepare_sessions_missing_user_handling(spark: SparkSession) -> None:
    """Checks that guest sessions with null, blank, or NaN user IDs keep a null USER_ID.
    Args:
        spark: Active SparkSession fixture.
    """
    sessions_df = spark.createDataFrame(
        [
            (
                "SESS-99",
                None,
                "2025-04-01 08:00:00",
                "2025-04-01 08:10:00",
                "WEB",
                "MOBILE",
                "Chrome",
                "Organic",
            ),
            (
                "SESS-100",
                "nan",
                "2025-04-01 09:00:00",
                "2025-04-01 09:10:00",
                "WEB",
                "Desktop",
                "Edge",
                "Direct",
            ),
        ],
        schema=SESSIONS_SCHEMA,
    )

    result_df = prepare_sessions_data(sessions=sessions_df)
    rows = {row["SESSION_ID"]: row for row in result_df.collect()}

    assert rows["SESS-99"]["USER_ID"] is None
    assert rows["SESS-100"]["USER_ID"] is None
