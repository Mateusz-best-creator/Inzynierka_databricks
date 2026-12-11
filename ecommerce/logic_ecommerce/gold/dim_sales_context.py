from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import coalesce, col, lit, row_number, when
from pyspark.sql.window import Window

from ecommerce.common_functions.config_utils import get_config, set_logger
from ecommerce.common_functions.delta_utils import create_table, optimize_vacuum_table


def prepare_dim_sales_context_data(
    silver_orders: DataFrame, silver_order_items: DataFrame | None = None
) -> DataFrame:
    """Builds a junk dimension of unique shipping, discount, and delivery SLA combinations.
    Args:
        silver_orders: Silver orders DataFrame.
        silver_order_items: Silver order_items Dataframe.
    Returns:
        Gold dim_sales_context DataFrame with distinct context combinations and SALES_CONTEXT_KEY.
    """
    base_df = silver_orders
    if (
        silver_order_items is not None
        and "DISCOUNT_AMOUNT" not in silver_orders.columns
    ):
        base_df = silver_orders.alias("so").join(
            silver_order_items.select(
                col("ORDER_ID"),
                col("DISCOUNT").alias("DISCOUNT_AMOUNT"),
            ).alias("soi"),
            on="ORDER_ID",
            how="left",
        )

    has_discount = "DISCOUNT_AMOUNT" in base_df.columns
    has_actual_delivery = "ACTUAL_DELIVERY_DATE" in base_df.columns
    has_estimated_delivery = "ESTIMATED_DELIVERY_DATE" in base_df.columns

    if has_discount:
        discount_logic = when(
            coalesce(col("DISCOUNT_AMOUNT"), lit(0)) > 0, lit("Discounted")
        ).otherwise(lit("Full Price"))
    else:
        discount_logic = lit("Full Price")

    if has_actual_delivery and has_estimated_delivery:
        sla_logic = (
            when(
                col("ACTUAL_DELIVERY_DATE").isNull()
                | col("ESTIMATED_DELIVERY_DATE").isNull(),
                lit("On-Time Delivery"),
            )
            .when(
                col("ACTUAL_DELIVERY_DATE") <= col("ESTIMATED_DELIVERY_DATE"),
                lit("On-Time Delivery"),
            )
            .otherwise(lit("Delayed Delivery"))
        )
    else:
        sla_logic = lit("On-Time Delivery")

    context_df = (
        base_df.withColumn(
            "shipping_method_clean", coalesce(col("SHIPPING_METHOD"), lit("Standard"))
        )
        .withColumn("discount_status", discount_logic)
        .withColumn("delivery_sla_status", sla_logic)
        .select(
            col("shipping_method_clean").alias("shipping_method"),
            col("discount_status"),
            col("delivery_sla_status"),
        )
        .dropDuplicates(["shipping_method", "discount_status", "delivery_sla_status"])
    )

    surrogate_window = Window.orderBy(
        "shipping_method", "discount_status", "delivery_sla_status"
    )

    return context_df.select(
        row_number().over(surrogate_window).alias("SALES_CONTEXT_KEY"),
        col("shipping_method").alias("SHIPPING_METHOD"),
        col("discount_status").alias("DISCOUNT_STATUS"),
        col("delivery_sla_status").alias("DELIVERY_SLA_STATUS"),
    )


def entry_point_dim_sales_context(
    spark: SparkSession, env: str, log_level: int
) -> None:
    """Runs the gold dim_sales_context ETL pipeline and writes the target Delta table.
    Args:
        spark: Active SparkSession instance.
        env: Target deployment environment (for example dev or prod).
        log_level: Logging threshold level.
    """

    logger = set_logger(log_level=log_level)
    logger.info("Running entry_point for gold dim_sales_context table.")

    config = get_config(
        env=env, layer="gold", config_filename="dim_sales_context.json"
    )[0]
    table_name_uc = str(
        config.get("table_name_uc") or config.get("table_name") or "dim_sales_context"
    )
    partition_key = config.get("partition_key", [])

    silver_orders_df = spark.read.table(
        f"databricks_{env}_domain.ecommerce_silver.orders"
    )
    silver_order_items_df = spark.read.table(
        f"databricks_{env}_domain.ecommerce_silver.order_items"
    )

    dim_sales_context_df = prepare_dim_sales_context_data(
        silver_orders=silver_orders_df,
        silver_order_items=silver_order_items_df,
    )

    create_table(
        source_data=dim_sales_context_df,
        table_name_uc=table_name_uc,
        partition_key=partition_key,
    )

    optimize_vacuum_table(spark=spark, table_name_uc=table_name_uc)
