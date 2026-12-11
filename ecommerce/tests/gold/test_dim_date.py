import datetime
from pyspark.sql import SparkSession

from ecommerce.logic_ecommerce.gold.dim_date import prepare_dim_date_data

EXPECTED_COLUMNS = [
    "DATE_KEY",
    "FULL_DATE",
    "MONTH",
    "QUARTER",
    "YEAR",
    "MONTH_NAME",
    "DAY_OF_MONTH",
    "DAY_OF_WEEK",
    "IS_WEEKEND",
]


def test_prepare_dim_date_schema_and_range(spark: SparkSession) -> None:
    """Checks dim_date output schema and row count for a given date range.
    Args:
        spark: Active SparkSession fixture.
    """
    result_df = prepare_dim_date_data(
        spark=spark, start_date="2025-05-01", end_date="2025-05-07"
    )

    assert result_df.columns == EXPECTED_COLUMNS
    assert result_df.count() == 7


def test_prepare_dim_date_iso_weekday_and_weekend_flags(spark: SparkSession) -> None:
    """Checks ISO day-of-week numbering, day of month, quarter labels, and weekend flags.
    Args:
        spark: Active SparkSession fixture.
    """
    result_df = prepare_dim_date_data(
        spark=spark, start_date="2025-05-05", end_date="2025-05-11"
    )
    rows = {row["FULL_DATE"]: row for row in result_df.collect()}

    monday = rows[datetime.date(2025, 5, 5)]
    assert monday["DAY_OF_MONTH"] == 5
    assert monday["DAY_OF_WEEK"] == 1
    assert monday["IS_WEEKEND"] == 0
    assert monday["QUARTER"] == "Q2"
    assert monday["MONTH_NAME"] == "May"

    saturday = rows[datetime.date(2025, 5, 10)]
    assert saturday["DAY_OF_WEEK"] == 6
    assert saturday["IS_WEEKEND"] == 1

    sunday = rows[datetime.date(2025, 5, 11)]
    assert sunday["DAY_OF_WEEK"] == 7
    assert sunday["IS_WEEKEND"] == 1
