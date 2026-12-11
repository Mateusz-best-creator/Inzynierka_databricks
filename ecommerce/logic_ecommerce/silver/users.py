from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    concat,
    lead,
    length,
    lit,
    lpad,
    regexp_replace,
    row_number,
    trim,
    upper,
    when,
)
from pyspark.sql.window import Window

from ecommerce.common_functions.config_utils import get_config, set_logger
from ecommerce.common_functions.delta_utils import create_table, optimize_vacuum_table


def normalize_user_id(user_id_col: Column) -> Column:
    """Standardizes raw user identifiers to the CUST-XXXXXXXXXX business key format.

    Args:
        user_id_col: PySpark Column containing raw user identifiers.

    Returns:
        PySpark Column with normalized CUST-prefixed user IDs, or null for empty or invalid values.
    """
    cleaned = upper(trim(user_id_col))
    return (
        when(
            cleaned.isNull() | cleaned.isin("", "NAN", "NONE", "NULL"),
            lit(None).cast("string"),
        )
        .when(
            cleaned.rlike(r"^CUST-\d+(\.0)?$"),
            concat(
                lit("CUST-"),
                lpad(
                    regexp_replace(regexp_replace(cleaned, r"^CUST-", ""), r"\.0$", ""),
                    10,
                    "0",
                ),
            ),
        )
        .when(
            cleaned.rlike(r"^\d+(\.0)?$"),
            concat(
                lit("CUST-"),
                lpad(regexp_replace(cleaned, r"\.0$", ""), 10, "0"),
            ),
        )
        .when(cleaned.startswith("CUST-"), cleaned)
        .otherwise(concat(lit("CUST-"), cleaned))
    )


def join_users_data(
    locations: DataFrame,
    user_contacts: DataFrame,
    user_locations: DataFrame,
    user_profiles: DataFrame,
    user_status_history: DataFrame,
    users: DataFrame,
) -> DataFrame:
    """Builds a unified SCD2 user table from customer history tables and sanitizes contacts.
    Args:
        locations: Raw bronze locations dictionary DataFrame.
        user_contacts: Raw bronze user email and phone DataFrame.
        user_locations: Raw bronze user location history DataFrame.
        user_profiles: Raw bronze user profile attributes DataFrame.
        user_status_history: Raw bronze user account status history DataFrame.
        users: Raw bronze core users DataFrame.
    Returns:
        Silver users DataFrame with continuous SCD2 validity intervals, IS_CURRENT flag,
        standardized CUST-prefixed USER_ID, cleaned contacts, and surrogate keys.
    """

    loc_from = user_locations.select(
        col("user_id"), col("valid_from").alias("timeline_point")
    )
    loc_to = user_locations.filter(col("valid_to").isNotNull()).select(
        col("user_id"), col("valid_to").alias("timeline_point")
    )
    status_from = user_status_history.select(
        col("user_id"), col("valid_from").alias("timeline_point")
    )
    status_to = user_status_history.filter(col("valid_to").isNotNull()).select(
        col("user_id"), col("valid_to").alias("timeline_point")
    )
    user_created = users.select(
        col("user_id"), col("created_at").alias("timeline_point")
    )

    user_timelines = (
        loc_from.union(loc_to)
        .union(status_from)
        .union(status_to)
        .union(user_created)
        .filter(col("timeline_point").isNotNull())
        .distinct()
    )

    timeline_window = Window.partitionBy("user_id").orderBy("timeline_point")
    ordered_user_timelines = user_timelines.select(
        col("user_id"),
        col("timeline_point").alias("valid_from"),
        lead("timeline_point").over(timeline_window).alias("valid_to"),
    )

    email_cleaned = trim(regexp_replace(col("co.email"), "@+", "@"))
    valid_email_expr = when(
        email_cleaned.rlike(r"^[^@\s]+@[^@\s]+\.[^@\s]+$"), email_cleaned
    ).otherwise(lit(None))

    phone_trimmed = trim(col("co.phone"))
    phone_digits = regexp_replace(phone_trimmed, r"[^0-9]", "")
    valid_phone_expr = when(length(phone_digits) >= 7, phone_trimmed).otherwise(
        lit(None)
    )

    surrogate_window = Window.orderBy(col("ot.user_id"), col("ot.valid_from"))

    joined_users_df = (
        ordered_user_timelines.alias("ot")
        .join(
            other=users.alias("u"),
            on=col("ot.user_id") == col("u.user_id"),
            how="inner",
        )
        .join(
            other=user_profiles.alias("pr"),
            on=col("ot.user_id") == col("pr.user_id"),
            how="left",
        )
        .join(
            other=user_contacts.alias("co"),
            on=col("ot.user_id") == col("co.user_id"),
            how="left",
        )
        .join(
            other=user_locations.alias("ul"),
            on=(col("ot.user_id") == col("ul.user_id"))
            & (col("ot.valid_from") >= col("ul.valid_from"))
            & (
                (col("ot.valid_from") < col("ul.valid_to"))
                | col("ul.valid_to").isNull()
            ),
            how="left",
        )
        .join(
            other=locations.alias("l"),
            on=col("ul.location_id") == col("l.location_id"),
            how="left",
        )
        .join(
            other=user_status_history.alias("s"),
            on=(col("ot.user_id") == col("s.user_id"))
            & (col("ot.valid_from") >= col("s.valid_from"))
            & ((col("ot.valid_from") < col("s.valid_to")) | col("s.valid_to").isNull()),
            how="left",
        )
        .select(
            row_number().over(surrogate_window).alias("USER_SURROGATE_KEY"),
            normalize_user_id(col("u.user_id")).alias("USER_ID"),
            col("pr.first_name").alias("FIRST_NAME"),
            col("pr.last_name").alias("LAST_NAME"),
            valid_email_expr.alias("EMAIL"),
            valid_phone_expr.alias("PHONE"),
            col("pr.birth_date").alias("BIRTH_DATE"),
            col("pr.gender").alias("GENDER"),
            col("l.city").alias("CITY"),
            col("l.state").alias("STATE"),
            col("l.zip_code").alias("ZIP_CODE"),
            col("l.country").alias("COUNTRY"),
            col("s.status").alias("STATUS"),
            col("u.created_at").alias("CREATED_AT"),
            col("ot.valid_from").alias("VALID_FROM"),
            col("ot.valid_to").alias("VALID_TO"),
            when(col("ot.valid_to").isNull(), lit(1))
            .otherwise(lit(0))
            .alias("IS_CURRENT"),
        )
    )

    return joined_users_df


def entry_point_users(spark: SparkSession, env: str, log_level: int) -> None:
    """Runs the silver users ETL pipeline and writes the target Delta table.
    Args:
        spark: Active SparkSession instance.
        env: Target deployment environment (for example dev or prod).
        log_level: Logging threshold level.
    """

    logger = set_logger(log_level=log_level)
    logger.info("Running entry_point for silver users table.")

    config = get_config(env=env, layer="silver", config_filename="users.json")[0]
    table_name_uc = config["table_name_uc"]
    partition_key = config["partition_key"]

    locations_df = spark.read.table(
        f"databricks_{env}_domain.ecommerce_bronze.locations"
    )
    user_contacts_df = spark.read.table(
        f"databricks_{env}_domain.ecommerce_bronze.user_contacts"
    )
    user_locations_df = spark.read.table(
        f"databricks_{env}_domain.ecommerce_bronze.user_locations"
    )
    user_profiles_df = spark.read.table(
        f"databricks_{env}_domain.ecommerce_bronze.user_profiles"
    )
    user_status_history_df = spark.read.table(
        f"databricks_{env}_domain.ecommerce_bronze.user_status_history"
    )
    users_mapping_df = spark.read.table(
        f"databricks_{env}_domain.ecommerce_bronze.users"
    )

    users_silver_df = join_users_data(
        locations=locations_df,
        user_contacts=user_contacts_df,
        user_locations=user_locations_df,
        user_profiles=user_profiles_df,
        user_status_history=user_status_history_df,
        users=users_mapping_df,
    )

    create_table(
        source_data=users_silver_df,
        table_name_uc=table_name_uc,
        partition_key=partition_key,
    )

    optimize_vacuum_table(spark=spark, table_name_uc=table_name_uc)
