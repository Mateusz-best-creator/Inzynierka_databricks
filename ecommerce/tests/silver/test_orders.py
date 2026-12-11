import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from ecommerce.logic_ecommerce.silver.orders import prepare_orders_data

ORDERS_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("session_id", StringType(), True),
        StructField("created_at", StringType(), True),
    ]
)

DETAILS_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), True),
        StructField("shipping_method", StringType(), True),
        StructField("shipping_cost", DoubleType(), True),
    ]
)

STATUS_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), True),
        StructField("current_status", StringType(), True),
        StructField("valid_from", StringType(), True),
    ]
)

ITEMS_SCHEMA = StructType(
    [
        StructField("order_item_id", StringType(), True),
        StructField("order_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("quantity", IntegerType(), True),
    ]
)

PRICING_SCHEMA = StructType(
    [
        StructField("order_item_id", StringType(), True),
        StructField("unit_price", DoubleType(), True),
        StructField("discount", DoubleType(), True),
    ]
)

EXPECTED_COLUMNS = [
    "ORDER_SURROGATE_KEY",
    "ORDER_ID",
    "TOTAL_AMOUNT",
    "FREIGHT_VALUE",
    "SHIPPING_METHOD",
    "CREATED_AT_TIMESTAMP",
    "PENDING_PAYMENT_TIMESTAMP",
    "PAID_TIMESTAMP",
    "PROCESSING_TIMESTAMP",
    "SHIPPED_TIMESTAMP",
    "DELIVERED_TIMESTAMP",
    "SESSION_ID",
    "USER_ID",
]


def test_prepare_orders_schema_and_empty_input(spark: SparkSession) -> None:
    """Checks silver orders output schema and empty input handling.
    Args:
        spark: Active SparkSession fixture.
    """
    result_df = prepare_orders_data(
        orders=spark.createDataFrame([], schema=ORDERS_SCHEMA),
        order_details=spark.createDataFrame([], schema=DETAILS_SCHEMA),
        order_status_history=spark.createDataFrame([], schema=STATUS_SCHEMA),
        order_items=spark.createDataFrame([], schema=ITEMS_SCHEMA),
        order_item_pricing=spark.createDataFrame([], schema=PRICING_SCHEMA),
    )

    assert result_df.columns == EXPECTED_COLUMNS
    assert result_df.count() == 0


def test_prepare_orders_calculations_and_status_pivots(spark: SparkSession) -> None:
    """Checks order totals, milestone timestamp pivoting, and natural USER_ID formatting.
    Args:
        spark: Active SparkSession fixture.
    """
    orders_df = spark.createDataFrame(
        [("ORD-100", "0000000010", "SESS-10", "2025-03-10 12:00:00")],
        schema=ORDERS_SCHEMA,
    )
    order_details_df = spark.createDataFrame(
        [("ORD-100", "EXPRESS", 10.0)],
        schema=DETAILS_SCHEMA,
    )
    order_status_df = spark.createDataFrame(
        [
            ("ORD-100", "PENDING_PAYMENT", "2025-03-10 12:01:00"),
            ("ORD-100", "PAID", "2025-03-10 12:05:00"),
            ("ORD-100", "SHIPPED", "2025-03-11 08:00:00"),
        ],
        schema=STATUS_SCHEMA,
    )
    order_items_df = spark.createDataFrame(
        [
            ("ITEM-1", "ORD-100", "PROD-1", 2),
            ("ITEM-2", "ORD-100", "PROD-2", 1),
        ],
        schema=ITEMS_SCHEMA,
    )
    order_pricing_df = spark.createDataFrame(
        [
            ("ITEM-1", 100.0, 10.0),
            ("ITEM-2", 50.0, 0.0),
        ],
        schema=PRICING_SCHEMA,
    )

    result_df = prepare_orders_data(
        orders=orders_df,
        order_details=order_details_df,
        order_status_history=order_status_df,
        order_items=order_items_df,
        order_item_pricing=order_pricing_df,
    )
    row = result_df.collect()[0]

    assert row["ORDER_ID"] == "ORD-100"
    assert row["TOTAL_AMOUNT"] == pytest.approx(240.0)
    assert row["FREIGHT_VALUE"] == pytest.approx(10.0)
    assert row["SHIPPING_METHOD"] == "EXPRESS"
    assert row["USER_ID"] == "CUST-0000000010"
    assert row["PENDING_PAYMENT_TIMESTAMP"] == "2025-03-10 12:01:00"
    assert row["PAID_TIMESTAMP"] == "2025-03-10 12:05:00"
    assert row["SHIPPED_TIMESTAMP"] == "2025-03-11 08:00:00"
    assert row["DELIVERED_TIMESTAMP"] is None


def test_prepare_orders_sanitization_and_missing_details(spark: SparkSession) -> None:
    """Checks corrupted date healing, swapped status realignment, negative sign fixes, and missing detail defaults.
    Args:
        spark: Active SparkSession fixture.
    """
    orders_df = spark.createDataFrame(
        [
            ("ORD-ERR", "77.0", "SESS-1", "1900-01-01 00:00:00"),
            ("ORD-EMPTY", None, "SESS-2", "2025-05-02 11:00:00"),
        ],
        schema=ORDERS_SCHEMA,
    )
    order_details_df = spark.createDataFrame(
        [("ORD-ERR", "EXPRESS", -15.0)],
        schema=DETAILS_SCHEMA,
    )
    order_status_df = spark.createDataFrame(
        [
            ("ORD-ERR", "PENDING_PAYMENT", "2025-04-10 10:01:00"),
            ("ORD-ERR", "PAID", "2025-04-11 15:00:00"),
            ("ORD-ERR", "SHIPPED", "2025-04-10 10:05:00"),
        ],
        schema=STATUS_SCHEMA,
    )
    order_items_df = spark.createDataFrame(
        [("ITEM-1", "ORD-ERR", "PROD-1", -2)],
        schema=ITEMS_SCHEMA,
    )
    order_pricing_df = spark.createDataFrame(
        [("ITEM-1", -50.0, -5.0)],
        schema=PRICING_SCHEMA,
    )

    result_df = prepare_orders_data(
        orders=orders_df,
        order_details=order_details_df,
        order_status_history=order_status_df,
        order_items=order_items_df,
        order_item_pricing=order_pricing_df,
    )
    rows = {row["ORDER_ID"]: row for row in result_df.collect()}

    err_row = rows["ORD-ERR"]
    assert err_row["CREATED_AT_TIMESTAMP"] == "2025-04-10 10:01:00"
    assert err_row["USER_ID"] == "CUST-0000000077"
    assert err_row["PAID_TIMESTAMP"] == "2025-04-10 10:05:00"
    assert err_row["SHIPPED_TIMESTAMP"] == "2025-04-11 15:00:00"
    assert err_row["FREIGHT_VALUE"] == pytest.approx(15.0)
    assert err_row["TOTAL_AMOUNT"] == pytest.approx(105.0)

    empty_row = rows["ORD-EMPTY"]
    assert empty_row["USER_ID"] is None
    assert empty_row["SHIPPING_METHOD"] is None
    assert empty_row["FREIGHT_VALUE"] == pytest.approx(0.0)
    assert empty_row["TOTAL_AMOUNT"] == pytest.approx(0.0)


def test_prepare_orders_user_id_normalization(spark: SparkSession) -> None:
    """Checks Excel float stripping, zero-padding to CUST-XXXXXXXXXX, and guest null handling.
    Args:
        spark: Active SparkSession fixture.
    """
    orders_df = spark.createDataFrame(
        [
            ("O1", "42", "S1", "2025-02-15 10:00:00"),
            ("O2", " 123.0 ", "S2", "2025-05-15 10:00:00"),
            ("O3", "cust-7", "S3", "2025-08-15 10:00:00"),
            ("O4", "nan", "S4", "2025-11-15 10:00:00"),
            ("O5", "", "S5", "2025-11-16 10:00:00"),
        ],
        schema=ORDERS_SCHEMA,
    )

    result_df = prepare_orders_data(
        orders=orders_df,
        order_details=spark.createDataFrame([], schema=DETAILS_SCHEMA),
        order_status_history=spark.createDataFrame([], schema=STATUS_SCHEMA),
        order_items=spark.createDataFrame([], schema=ITEMS_SCHEMA),
        order_item_pricing=spark.createDataFrame([], schema=PRICING_SCHEMA),
    )
    rows = {row["ORDER_ID"]: row for row in result_df.collect()}

    assert rows["O1"]["USER_ID"] == "CUST-0000000042"
    assert rows["O2"]["USER_ID"] == "CUST-0000000123"
    assert rows["O3"]["USER_ID"] == "CUST-0000000007"
    assert rows["O4"]["USER_ID"] is None
    assert rows["O5"]["USER_ID"] is None
