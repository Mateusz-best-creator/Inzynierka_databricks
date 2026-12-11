from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    coalesce,
    col,
    count,
    countDistinct,
    greatest,
    hour,
    lag,
    lit,
    minute,
    round as spark_round,
    row_number,
    second,
    sum as spark_sum,
    to_date,
    trim,
    unix_timestamp,
    when,
)
from pyspark.sql.window import Window

from ecommerce.common_functions.config_utils import get_config, set_logger
from ecommerce.common_functions.delta_utils import create_table, optimize_vacuum_table


def prepare_fact_sales_data(
    silver_orders: DataFrame,
    silver_order_items: DataFrame,
    silver_payments: DataFrame,
    silver_users: DataFrame,
    dim_date: DataFrame,
    dim_time: DataFrame,
    dim_session: DataFrame,
    dim_user: DataFrame,
    dim_geography: DataFrame,
    dim_product: DataFrame,
    dim_payment_type: DataFrame,
    dim_sales_context: DataFrame,
    silver_products: DataFrame | None = None,
) -> DataFrame:
    """Builds the line-item sales fact table with dimension keys and financial and fulfillment metrics.
    Args:
        silver_orders: Silver orders header DataFrame with natural USER_ID foreign key.
        silver_order_items: Silver order items DataFrame defining the table grain.
        silver_payments: Silver payments DataFrame aggregated to order level before joining.
        silver_users: Silver SCD2 users DataFrame used for point-in-time user and geography lookup.
        dim_date: Gold dim_date DataFrame used across four order date roles.
        dim_time: Gold dim_time DataFrame.
        dim_session: Gold dim_session DataFrame.
        dim_user: Gold dim_user DataFrame.
        dim_geography: Gold dim_geography DataFrame.
        dim_product: Gold SCD2 dim_product DataFrame.
        dim_payment_type: Gold dim_payment_type DataFrame.
        dim_sales_context: Gold dim_sales_context DataFrame.
        silver_products: Optional Silver products DataFrame used for physical weight and dimensions.
    Returns:
        Gold fact_sales DataFrame with surrogate foreign keys, additive line-level revenue,
        proportionally allocated freight, margin, weight, volume, and SLA timings.
    """

    payment_rank_win = Window.partitionBy("ORDER_ID").orderBy(
        col("PAYMENT_INSTALLMENTS").desc_nulls_last(),
        col("PAYMENT_TYPE").asc_nulls_last(),
    )

    primary_payments = (
        silver_payments.withColumn("rn", row_number().over(payment_rank_win))
        .filter(col("rn") == 1)
        .select(
            col("ORDER_ID"),
            col("PAYMENT_TYPE").alias("primary_payment_type"),
            col("PAYMENT_INSTALLMENTS").alias("payment_installments_count"),
        )
    )

    payment_counts = silver_payments.groupBy("ORDER_ID").agg(
        countDistinct("PAYMENT_TYPE").alias("payment_methods_used_count")
    )

    payments_agg = primary_payments.join(
        payment_counts, on="ORDER_ID", how="left"
    ).withColumn(
        "installment_tier",
        when(
            coalesce(col("payment_installments_count"), lit(1)) <= 1,
            lit("Single Payment"),
        )
        .when(
            col("payment_installments_count").between(2, 3),
            lit("2-3 Installments"),
        )
        .otherwise(lit("4+ Installments")),
    )

    has_processing_ts = "PROCESSING_TIMESTAMP" in silver_orders.columns
    has_user_zip = "ZIP_CODE" in silver_users.columns
    has_geo_zip = "ZIP_CODE" in dim_geography.columns

    base_select_cols = [
        col("soi.ORDER_ID"),
        col("soi.ITEM_SEQUENCE"),
        col("soi.PRODUCT_ID"),
        col("soi.QUANTITY"),
        col("soi.UNIT_PRICE"),
        col("soi.DISCOUNT"),
        col("so.FREIGHT_VALUE"),
        col("so.SHIPPING_METHOD"),
        col("so.CREATED_AT_TIMESTAMP"),
        col("so.PAID_TIMESTAMP"),
        (
            col("so.PROCESSING_TIMESTAMP")
            if has_processing_ts
            else lit(None).cast("timestamp").alias("PROCESSING_TIMESTAMP")
        ),
        col("so.SHIPPED_TIMESTAMP"),
        col("so.DELIVERED_TIMESTAMP"),
        col("so.SESSION_ID"),
        col("su.USER_SURROGATE_KEY"),
        col("su.CITY"),
        col("su.STATE"),
        col("su.COUNTRY"),
        (
            col("su.ZIP_CODE")
            if has_user_zip
            else lit(None).cast("string").alias("ZIP_CODE")
        ),
        col("pa.payment_installments_count"),
        col("pa.payment_methods_used_count"),
        col("pa.primary_payment_type"),
        col("pa.installment_tier"),
    ]

    sales_base = (
        silver_order_items.alias("soi")
        .join(silver_orders.alias("so"), on="ORDER_ID", how="left")
        .join(payments_agg.alias("pa"), on="ORDER_ID", how="left")
        .join(
            silver_users.alias("su"),
            (col("so.USER_ID") == col("su.USER_ID"))
            & (col("so.CREATED_AT_TIMESTAMP") >= col("su.VALID_FROM"))
            & (
                (col("so.CREATED_AT_TIMESTAMP") < col("su.VALID_TO"))
                | col("su.VALID_TO").isNull()
            ),
            "left",
        )
        .select(*base_select_cols)
    )

    order_part_win = Window.partitionBy("ORDER_ID")
    order_seq_win = Window.partitionBy("ORDER_ID").orderBy(
        col("ITEM_SEQUENCE").asc_nulls_last(),
        col("PRODUCT_ID").asc_nulls_last(),
    )
    order_cum_win = order_seq_win.rowsBetween(
        Window.unboundedPreceding, Window.currentRow
    )

    sales_measures = (
        sales_base.withColumn(
            "gross_item_amount", spark_round(col("QUANTITY") * col("UNIT_PRICE"), 2)
        )
        .withColumn(
            "line_discount_amount",
            spark_round(col("QUANTITY") * coalesce(col("DISCOUNT"), lit(0.0)), 2),
        )
        .withColumn(
            "net_item_amount",
            spark_round(col("gross_item_amount") - col("line_discount_amount"), 2),
        )
        .withColumn(
            "order_net_total",
            spark_sum(greatest(col("net_item_amount"), lit(0.0))).over(order_part_win),
        )
        .withColumn("order_item_count", count(lit(1)).over(order_part_win))
        .withColumn("order_item_rn", row_number().over(order_seq_win))
        .withColumn(
            "freight_weight",
            when(
                col("order_net_total") > 0,
                greatest(col("net_item_amount"), lit(0.0)),
            ).otherwise(lit(1.0)),
        )
        .withColumn(
            "freight_weight_total",
            when(col("order_net_total") > 0, col("order_net_total")).otherwise(
                col("order_item_count").cast("double")
            ),
        )
        .withColumn(
            "cum_freight_weight",
            spark_sum(col("freight_weight")).over(order_cum_win),
        )
        .withColumn(
            "cum_freight_allocated",
            when(col("FREIGHT_VALUE").isNull(), lit(None).cast("double"))
            .when(
                col("order_item_rn") == col("order_item_count"),
                spark_round(col("FREIGHT_VALUE"), 2),
            )
            .otherwise(
                spark_round(
                    col("FREIGHT_VALUE")
                    * col("cum_freight_weight")
                    / col("freight_weight_total"),
                    2,
                )
            ),
        )
        .withColumn(
            "allocated_freight_value",
            when(col("FREIGHT_VALUE").isNull(), lit(None).cast("double")).otherwise(
                spark_round(
                    col("cum_freight_allocated")
                    - coalesce(
                        lag("cum_freight_allocated", 1).over(order_seq_win), lit(0.0)
                    ),
                    2,
                )
            ),
        )
        .withColumn(
            "shipping_method_clean", coalesce(col("SHIPPING_METHOD"), lit("Standard"))
        )
        .withColumn(
            "discount_status",
            when(col("line_discount_amount") > 0, lit("Discounted")).otherwise(
                lit("Full Price")
            ),
        )
        .withColumn("order_date", to_date("CREATED_AT_TIMESTAMP"))
        .withColumn("paid_date", to_date("PAID_TIMESTAMP"))
        .withColumn("shipped_date", to_date("SHIPPED_TIMESTAMP"))
        .withColumn("delivered_date", to_date("DELIVERED_TIMESTAMP"))
        .withColumn("order_hour", hour("CREATED_AT_TIMESTAMP"))
        .withColumn("order_minute", minute("CREATED_AT_TIMESTAMP"))
        .withColumn("order_second", second("CREATED_AT_TIMESTAMP"))
    )

    if has_user_zip and has_geo_zip:
        geo_dedup = dim_geography.dropDuplicates(
            ["CITY", "STATE", "COUNTRY", "ZIP_CODE"]
        )
        geo_join_cond = (
            (trim(col("sm.CITY")) == trim(col("dg.CITY")))
            & (trim(col("sm.STATE")) == trim(col("dg.STATE")))
            & (trim(col("sm.COUNTRY")) == trim(col("dg.COUNTRY")))
            & (
                coalesce(trim(col("sm.ZIP_CODE")), lit(""))
                == coalesce(trim(col("dg.ZIP_CODE")), lit(""))
            )
        )
    else:
        geo_dedup = dim_geography.dropDuplicates(["CITY", "STATE", "COUNTRY"])
        geo_join_cond = (
            (trim(col("sm.CITY")) == trim(col("dg.CITY")))
            & (trim(col("sm.STATE")) == trim(col("dg.STATE")))
            & (trim(col("sm.COUNTRY")) == trim(col("dg.COUNTRY")))
        )

    if "INSTALLMENT_TIER" in dim_payment_type.columns:
        dpt_dedup = dim_payment_type.dropDuplicates(
            ["PAYMENT_TYPE_NAME", "INSTALLMENT_TIER"]
        )
        dpt_join_cond = (
            col("sm.primary_payment_type") == col("dpt.PAYMENT_TYPE_NAME")
        ) & (col("sm.installment_tier") == col("dpt.INSTALLMENT_TIER"))
    else:
        dpt_dedup = dim_payment_type.dropDuplicates(["PAYMENT_TYPE_NAME"])
        dpt_join_cond = col("sm.primary_payment_type") == col("dpt.PAYMENT_TYPE_NAME")

    if "DISCOUNT_STATUS" in dim_sales_context.columns:
        dsc_dedup = dim_sales_context.dropDuplicates(
            ["SHIPPING_METHOD", "DISCOUNT_STATUS"]
        )
        dsc_join_cond = (
            col("sm.shipping_method_clean") == col("dsc.SHIPPING_METHOD")
        ) & (col("sm.discount_status") == col("dsc.DISCOUNT_STATUS"))
    else:
        dsc_dedup = dim_sales_context.dropDuplicates(["SHIPPING_METHOD"])
        dsc_join_cond = col("sm.shipping_method_clean") == col("dsc.SHIPPING_METHOD")

    fact_df = (
        sales_measures.alias("sm")
        .join(
            dim_date.alias("dd_ord"),
            col("sm.order_date") == col("dd_ord.FULL_DATE"),
            "left",
        )
        .join(
            dim_date.alias("dd_pay"),
            col("sm.paid_date") == col("dd_pay.FULL_DATE"),
            "left",
        )
        .join(
            dim_date.alias("dd_shp"),
            col("sm.shipped_date") == col("dd_shp.FULL_DATE"),
            "left",
        )
        .join(
            dim_date.alias("dd_del"),
            col("sm.delivered_date") == col("dd_del.FULL_DATE"),
            "left",
        )
        .join(
            dim_time.alias("dt"),
            (col("sm.order_hour") == col("dt.HOUR"))
            & (col("sm.order_minute") == col("dt.MINUTE"))
            & (col("sm.order_second") == col("dt.SECONDS")),
            "left",
        )
        .join(
            dim_session.alias("ds"),
            col("sm.SESSION_ID") == col("ds.SESSION_ID"),
            "left",
        )
        .join(
            dim_user.alias("du"),
            col("sm.USER_SURROGATE_KEY") == col("du.USER_SURROGATE_KEY"),
            "left",
        )
        .join(
            geo_dedup.alias("dg"),
            geo_join_cond,
            "left",
        )
        .join(
            dpt_dedup.alias("dpt"),
            dpt_join_cond,
            "left",
        )
        .join(
            dsc_dedup.alias("dsc"),
            dsc_join_cond,
            "left",
        )
        .join(
            dim_product.alias("dp"),
            (col("sm.PRODUCT_ID") == col("dp.PRODUCT_ID"))
            & (col("sm.CREATED_AT_TIMESTAMP") >= col("dp.VALID_FROM"))
            & (
                (col("sm.CREATED_AT_TIMESTAMP") < col("dp.VALID_TO"))
                | col("dp.VALID_TO").isNull()
            ),
            "left",
        )
    )

    if silver_products is not None:
        sp_dedup = silver_products.select(
            col("PRODUCT_ID"),
            col("VALID_FROM"),
            col("WEIGHT_G"),
            col("LENGTH_CM"),
            col("WIDTH_CM"),
            col("HEIGHT_CM"),
        ).dropDuplicates(["PRODUCT_ID", "VALID_FROM"])

        fact_df = fact_df.join(
            sp_dedup.alias("sp"),
            (col("dp.PRODUCT_ID") == col("sp.PRODUCT_ID"))
            & (col("dp.VALID_FROM") == col("sp.VALID_FROM")),
            "left",
        )
        weight_col = col("sp.WEIGHT_G")
        length_col = col("sp.LENGTH_CM")
        width_col = col("sp.WIDTH_CM")
        height_col = col("sp.HEIGHT_CM")
        has_weight = True
        has_dims = True
    else:
        has_weight = "WEIGHT_G" in dim_product.columns
        has_dims = {"LENGTH_CM", "WIDTH_CM", "HEIGHT_CM"}.issubset(
            set(dim_product.columns)
        )
        weight_col = col("dp.WEIGHT_G") if has_weight else lit(0.0)
        length_col = col("dp.LENGTH_CM") if has_dims else lit(0.0)
        width_col = col("dp.WIDTH_CM") if has_dims else lit(0.0)
        height_col = col("dp.HEIGHT_CM") if has_dims else lit(0.0)

    unit_cost_price = coalesce(
        col("dp.COST_PRICE"),
        col("dp.BASE_PRICE") * lit(0.7),
        col("sm.UNIT_PRICE") * lit(0.7),
    )
    total_cost = unit_cost_price * col("sm.QUANTITY")

    raw_minutes_to_pay = (
        unix_timestamp("sm.PAID_TIMESTAMP") - unix_timestamp("sm.CREATED_AT_TIMESTAMP")
    ) / 60

    raw_hours_to_process = when(
        col("sm.PROCESSING_TIMESTAMP").isNotNull(),
        (
            unix_timestamp("sm.PROCESSING_TIMESTAMP")
            - unix_timestamp("sm.PAID_TIMESTAMP")
        )
        / 3600,
    ).otherwise(
        (unix_timestamp("sm.SHIPPED_TIMESTAMP") - unix_timestamp("sm.PAID_TIMESTAMP"))
        / 3600
    )

    raw_hours_to_ship = when(
        col("sm.PROCESSING_TIMESTAMP").isNotNull(),
        (
            unix_timestamp("sm.SHIPPED_TIMESTAMP")
            - unix_timestamp("sm.PROCESSING_TIMESTAMP")
        )
        / 3600,
    ).otherwise(
        (unix_timestamp("sm.SHIPPED_TIMESTAMP") - unix_timestamp("sm.PAID_TIMESTAMP"))
        / 3600
    )

    raw_hours_to_deliver = (
        unix_timestamp("sm.DELIVERED_TIMESTAMP")
        - unix_timestamp("sm.SHIPPED_TIMESTAMP")
    ) / 3600

    raw_fulfillment_days = (
        unix_timestamp("sm.DELIVERED_TIMESTAMP")
        - unix_timestamp("sm.CREATED_AT_TIMESTAMP")
    ) / 86400

    total_weight_expr = (
        (coalesce(weight_col, lit(0.0)) * col("sm.QUANTITY")).cast("integer")
        if has_weight
        else lit(0)
    )
    total_volume_expr = (
        (
            coalesce(length_col, lit(0.0))
            * coalesce(width_col, lit(0.0))
            * coalesce(height_col, lit(0.0))
            * col("sm.QUANTITY")
        ).cast("integer")
        if has_dims
        else lit(0)
    )

    fact_final = (
        fact_df.withColumn(
            "net_profit_margin",
            when(
                col("sm.net_item_amount") > 0,
                (col("sm.net_item_amount") - total_cost) / col("sm.net_item_amount"),
            ).otherwise(lit(0.0)),
        )
        .withColumn("minutes_to_pay", greatest(raw_minutes_to_pay, lit(0.0)))
        .withColumn("hours_to_process", greatest(raw_hours_to_process, lit(0.0)))
        .withColumn("hours_to_ship", greatest(raw_hours_to_ship, lit(0.0)))
        .withColumn("hours_to_deliver", greatest(raw_hours_to_deliver, lit(0.0)))
        .withColumn("total_fulfillment_days", greatest(raw_fulfillment_days, lit(0.0)))
    )

    return fact_final.select(
        col("dd_ord.DATE_KEY").alias("ORDER_DATE_KEY"),
        col("dt.TIME_KEY").alias("ORDER_TIME_KEY"),
        col("dd_pay.DATE_KEY").alias("PAID_DATE_KEY"),
        col("dd_shp.DATE_KEY").alias("SHIPPED_DATE_KEY"),
        col("dd_del.DATE_KEY").alias("DELIVERED_DATE_KEY"),
        col("du.USER_SURROGATE_KEY"),
        col("dg.GEOGRAPHY_KEY"),
        col("dp.PRODUCT_SURROGATE_KEY"),
        col("ds.SESSION_SURROGATE_KEY"),
        col("dpt.PAYMENT_TYPE_KEY"),
        col("dsc.SALES_CONTEXT_KEY"),
        col("sm.ORDER_ID"),
        col("sm.ITEM_SEQUENCE"),
        col("sm.QUANTITY"),
        col("sm.UNIT_PRICE"),
        spark_round(unit_cost_price, 2).alias("UNIT_COST_PRICE"),
        col("sm.line_discount_amount").alias("DISCOUNT_AMOUNT"),
        col("sm.gross_item_amount").alias("GROSS_ITEM_AMOUNT"),
        col("sm.net_item_amount").alias("NET_ITEM_AMOUNT"),
        col("sm.allocated_freight_value").alias("FREIGHT_VALUE"),
        spark_round(
            col("sm.net_item_amount")
            + coalesce(col("sm.allocated_freight_value"), lit(0.0)),
            2,
        ).alias("TOTAL_LINE_AMOUNT"),
        col("net_profit_margin").cast("decimal(10,2)").alias("NET_PROFIT_MARGIN"),
        total_weight_expr.alias("TOTAL_ITEM_WEIGHT_G"),
        total_volume_expr.alias("TOTAL_ITEM_VOLUME_CM3"),
        col("sm.payment_installments_count").alias("PAYMENT_INSTALLMENTS_COUNT"),
        col("sm.payment_methods_used_count").alias("PAYMENT_METHODS_USED_COUNT"),
        col("minutes_to_pay").cast("integer").alias("MINUTES_TO_PAY"),
        col("hours_to_process").cast("integer").alias("HOURS_TO_PROCESS"),
        col("hours_to_ship").cast("integer").alias("HOURS_TO_SHIP"),
        col("hours_to_deliver").cast("integer").alias("HOURS_TO_DELIVER"),
        col("total_fulfillment_days")
        .cast("decimal(10,2)")
        .alias("TOTAL_FULFILLMENT_DAYS"),
    )


def entry_point_fact_sales(spark: SparkSession, env: str, log_level: int) -> None:
    """Runs the gold fact_sales ETL pipeline and writes the partitioned Delta table.
    Args:
        spark: Active SparkSession instance.
        env: Target deployment environment (for example dev or prod).
        log_level: Logging threshold level.
    """

    logger = set_logger(log_level=log_level)
    logger.info("Running entry_point for gold fact_sales table.")

    config = get_config(env=env, layer="gold", config_filename="fact_sales.json")[0]
    table_name_uc = str(
        config.get("table_name_uc") or config.get("table_name") or "fact_sales"
    )
    partition_key = config.get("partition_key", [])

    silver_orders_df = spark.read.table(
        f"databricks_{env}_domain.ecommerce_silver.orders"
    )
    silver_order_items_df = spark.read.table(
        f"databricks_{env}_domain.ecommerce_silver.order_items"
    )
    silver_payments_df = spark.read.table(
        f"databricks_{env}_domain.ecommerce_silver.payments"
    )
    silver_users_df = spark.read.table(
        f"databricks_{env}_domain.ecommerce_silver.users"
    )
    silver_products_df = spark.read.table(
        f"databricks_{env}_domain.ecommerce_silver.products"
    )

    dim_date_df = spark.read.table(f"databricks_{env}_domain.ecommerce_gold.dim_date")
    dim_time_df = spark.read.table(f"databricks_{env}_domain.ecommerce_gold.dim_time")
    dim_session_df = spark.read.table(
        f"databricks_{env}_domain.ecommerce_gold.dim_session"
    )
    dim_user_df = spark.read.table(f"databricks_{env}_domain.ecommerce_gold.dim_user")
    dim_geography_df = spark.read.table(
        f"databricks_{env}_domain.ecommerce_gold.dim_geography"
    )
    dim_product_df = spark.read.table(
        f"databricks_{env}_domain.ecommerce_gold.dim_product"
    )
    dim_payment_type_df = spark.read.table(
        f"databricks_{env}_domain.ecommerce_gold.dim_payment_type"
    )
    dim_sales_context_df = spark.read.table(
        f"databricks_{env}_domain.ecommerce_gold.dim_sales_context"
    )

    fact_sales_df = prepare_fact_sales_data(
        silver_orders=silver_orders_df,
        silver_order_items=silver_order_items_df,
        silver_payments=silver_payments_df,
        silver_users=silver_users_df,
        dim_date=dim_date_df,
        dim_time=dim_time_df,
        dim_session=dim_session_df,
        dim_user=dim_user_df,
        dim_geography=dim_geography_df,
        dim_product=dim_product_df,
        dim_payment_type=dim_payment_type_df,
        dim_sales_context=dim_sales_context_df,
        silver_products=silver_products_df,
    )

    create_table(
        source_data=fact_sales_df,
        table_name_uc=table_name_uc,
        partition_key=partition_key,
    )

    optimize_vacuum_table(spark=spark, table_name_uc=table_name_uc)
