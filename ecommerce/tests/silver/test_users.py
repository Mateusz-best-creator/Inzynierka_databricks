from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from ecommerce.logic_ecommerce.silver.users import join_users_data

LOCATIONS_SCHEMA = StructType(
    [
        StructField("location_id", StringType(), True),
        StructField("city", StringType(), True),
        StructField("state", StringType(), True),
        StructField("zip_code", StringType(), True),
        StructField("country", StringType(), True),
    ]
)

CONTACTS_SCHEMA = StructType(
    [
        StructField("user_id", StringType(), True),
        StructField("email", StringType(), True),
        StructField("phone", StringType(), True),
    ]
)

USER_LOCATIONS_SCHEMA = StructType(
    [
        StructField("id", IntegerType(), True),
        StructField("user_id", StringType(), True),
        StructField("location_id", StringType(), True),
        StructField("valid_from", StringType(), True),
        StructField("valid_to", StringType(), True),
        StructField("is_current", IntegerType(), True),
    ]
)

PROFILES_SCHEMA = StructType(
    [
        StructField("user_id", StringType(), True),
        StructField("first_name", StringType(), True),
        StructField("last_name", StringType(), True),
        StructField("birth_date", StringType(), True),
        StructField("gender", StringType(), True),
    ]
)

STATUS_SCHEMA = StructType(
    [
        StructField("id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("status", StringType(), True),
        StructField("status_change_description", StringType(), True),
        StructField("valid_from", StringType(), True),
        StructField("valid_to", StringType(), True),
        StructField("is_current", IntegerType(), True),
    ]
)

USERS_SCHEMA = StructType(
    [
        StructField("user_id", StringType(), True),
        StructField("customer_unique_id", StringType(), True),
        StructField("created_at", StringType(), True),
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
    "GENDER",
    "CITY",
    "STATE",
    "ZIP_CODE",
    "COUNTRY",
    "STATUS",
    "CREATED_AT",
    "VALID_FROM",
    "VALID_TO",
    "IS_CURRENT",
]


def test_join_users_schema_and_empty_input(spark: SparkSession) -> None:
    """Checks silver users output schema and empty input handling.
    Args:
        spark: Active SparkSession fixture.
    """
    result_df = join_users_data(
        locations=spark.createDataFrame([], schema=LOCATIONS_SCHEMA),
        user_contacts=spark.createDataFrame([], schema=CONTACTS_SCHEMA),
        user_locations=spark.createDataFrame([], schema=USER_LOCATIONS_SCHEMA),
        user_profiles=spark.createDataFrame([], schema=PROFILES_SCHEMA),
        user_status_history=spark.createDataFrame([], schema=STATUS_SCHEMA),
        users=spark.createDataFrame([], schema=USERS_SCHEMA),
    )

    assert result_df.columns == EXPECTED_COLUMNS
    assert result_df.count() == 0


def test_join_users_scd2_timeline_slicing(spark: SparkSession) -> None:
    """Checks SCD2 timeline slicing, CUST- ID formatting, and IS_CURRENT flags on location change.
    Args:
        spark: Active SparkSession fixture.
    """
    locations_df = spark.createDataFrame(
        [
            ("LOC-1", "Gdansk", "Pomorskie", "80-001", "Poland"),
            ("LOC-2", "Warszawa", "Mazowieckie", "00-001", "Poland"),
        ],
        schema=LOCATIONS_SCHEMA,
    )
    contacts_df = spark.createDataFrame(
        [("0000000001", "jan@example.com", "123456789")],
        schema=CONTACTS_SCHEMA,
    )
    profiles_df = spark.createDataFrame(
        [("0000000001", "Jan", "Kowalski", "1999-05-10", "M")],
        schema=PROFILES_SCHEMA,
    )
    users_df = spark.createDataFrame(
        [("0000000001", "CUST-0000000001", "2025-01-01 00:00:00")],
        schema=USERS_SCHEMA,
    )
    user_locations_df = spark.createDataFrame(
        [
            (
                1,
                "0000000001",
                "LOC-1",
                "2025-01-01 00:00:00",
                "2025-06-01 00:00:00",
                0,
            ),
            (2, "0000000001", "LOC-2", "2025-06-01 00:00:00", None, 1),
        ],
        schema=USER_LOCATIONS_SCHEMA,
    )
    status_df = spark.createDataFrame(
        [("ST-1", "0000000001", "ACTIVE", "Initial", "2025-01-01 00:00:00", None, 1)],
        schema=STATUS_SCHEMA,
    )

    result_df = join_users_data(
        locations=locations_df,
        user_contacts=contacts_df,
        user_locations=user_locations_df,
        user_profiles=profiles_df,
        user_status_history=status_df,
        users=users_df,
    )
    rows = sorted(result_df.collect(), key=lambda r: r["VALID_FROM"])

    assert len(rows) == 2
    assert rows[0]["USER_ID"] == "CUST-0000000001"
    assert rows[0]["CITY"] == "Gdansk"
    assert rows[0]["VALID_FROM"] == "2025-01-01 00:00:00"
    assert rows[0]["VALID_TO"] == "2025-06-01 00:00:00"
    assert rows[0]["IS_CURRENT"] == 0

    assert rows[1]["USER_ID"] == "CUST-0000000001"
    assert rows[1]["CITY"] == "Warszawa"
    assert rows[1]["VALID_FROM"] == "2025-06-01 00:00:00"
    assert rows[1]["VALID_TO"] is None
    assert rows[1]["IS_CURRENT"] == 1


def test_join_users_contact_sanitization(spark: SparkSession) -> None:
    """Checks email/phone cleanup, invalid contact nullification, and USER_ID normalization.
    Args:
        spark: Active SparkSession fixture.
    """
    users_df = spark.createDataFrame(
        [
            ("1", "CUST-0000000001", "2025-01-01 00:00:00"),
            ("2.0", "CUST-0000000002", "2025-01-01 00:00:00"),
        ],
        schema=USERS_SCHEMA,
    )
    contacts_df = spark.createDataFrame(
        [
            ("1", " jan@@example.com ", " 123-456-789 "),
            ("2.0", "broken_email_no_at", "123"),
        ],
        schema=CONTACTS_SCHEMA,
    )

    result_df = join_users_data(
        locations=spark.createDataFrame([], schema=LOCATIONS_SCHEMA),
        user_contacts=contacts_df,
        user_locations=spark.createDataFrame([], schema=USER_LOCATIONS_SCHEMA),
        user_profiles=spark.createDataFrame([], schema=PROFILES_SCHEMA),
        user_status_history=spark.createDataFrame([], schema=STATUS_SCHEMA),
        users=users_df,
    )
    rows = {r["USER_ID"]: r for r in result_df.collect()}

    assert rows["CUST-0000000001"]["EMAIL"] == "jan@example.com"
    assert rows["CUST-0000000001"]["PHONE"] == "123-456-789"
    assert rows["CUST-0000000002"]["EMAIL"] is None
    assert rows["CUST-0000000002"]["PHONE"] is None
