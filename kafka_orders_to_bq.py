
import argparse
import time

from datetime import datetime, timezone

from google.cloud import bigquery

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T


# ==========================================================
# 1. APPLICATION ARGUMENTS
# ==========================================================

parser = argparse.ArgumentParser()

parser.add_argument(
    "--project",
    default="helpful-cosine-398010"
)

parser.add_argument(
    "--dataset",
    default="retailstream_360"
)

parser.add_argument(
    "--table",
    default="orders"
)

parser.add_argument(
    "--staging-table",
    default="orders_stg"
)

parser.add_argument(
    "--reject-table",
    default="orders_rejects"
)

parser.add_argument(
    "--bq-location",
    default="us-central1"
)

parser.add_argument(
    "--checkpoint",
    default=(
        "gs://kafka-dataproc-sreeram/"
        "checkpoints/kafka_orders_to_bq/"
    )
)

parser.add_argument(
    "--bootstrap",
    default=(
        "bootstrap-ry7okbi8h.396ab726f."
        "us-central1.managedkafka.s.cloud.goog:9092"
    )
)

parser.add_argument(
    "--topic",
    default="order_details"
)

parser.add_argument(
    "--run-seconds",
    type=int,
    default=300
)

parser.add_argument(
    "--poll-seconds",
    type=int,
    default=30
)

parser.add_argument(
    "--max-offsets",
    type=int,
    default=10000
)

args = parser.parse_args()

if min(
    args.run_seconds,
    args.poll_seconds,
    args.max_offsets
) <= 0:

    parser.error(
        "Runtime arguments must be positive integers"
    )


# ==========================================================
# 2. SPARK SESSION CONFIGURATION
# ==========================================================

spark = (
    SparkSession.builder
    .appName("RetailStream-Kafka-to-BigQuery")
    .config("spark.sql.adaptive.enabled", "false")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


# ==========================================================
# 3. BIGQUERY CONFIGURATION
# ==========================================================

bq_client = bigquery.Client(
    project=args.project,
    location=args.bq_location
)

DATASET_ID = f"{args.project}.{args.dataset}"

TARGET_TABLE = f"{DATASET_ID}.{args.table}"

STAGING_TABLE = f"{DATASET_ID}.{args.staging_table}"

REJECT_TABLE = f"{DATASET_ID}.{args.reject_table}"


# Execution metrics

TOTAL_RECORDS = 0
TOTAL_VALID_RECORDS = 0
TOTAL_REJECTED_RECORDS = 0

STAGING_COLUMN_ORDER = []


# ==========================================================
# 4. KAFKA MESSAGE SCHEMA
# ==========================================================

order_schema = T.StructType([

    T.StructField("event_id", T.StringType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("schema_version", T.IntegerType()),

    T.StructField("order_id", T.StringType()),
    T.StructField("customer_id", T.StringType()),

    T.StructField("product_id", T.StringType()),
    T.StructField("product_name", T.StringType()),
    T.StructField("category", T.StringType()),

    T.StructField("quantity", T.IntegerType()),
    T.StructField("unit_price", T.LongType()),
    T.StructField("total_amount", T.LongType()),

    T.StructField("currency", T.StringType()),
    T.StructField("city", T.StringType()),

    T.StructField("payment_method", T.StringType()),
    T.StructField("order_status", T.StringType()),

    T.StructField("event_timestamp", T.TimestampType()),

    T.StructField("_corrupt_record", T.StringType())

])


# ==========================================================
# 5. BIGQUERY EXPECTED SCHEMA - 27 COLUMNS
# ==========================================================

BQ_COLUMNS = [

    ("event_id", "STRING"),
    ("event_type", "STRING"),
    ("schema_version", "INT64"),

    ("order_id", "STRING"),
    ("customer_id", "STRING"),

    ("product_id", "STRING"),
    ("product_name", "STRING"),
    ("category", "STRING"),

    ("quantity", "INT64"),
    ("unit_price", "INT64"),
    ("total_amount", "INT64"),

    ("currency", "STRING"),
    ("city", "STRING"),

    ("payment_method", "STRING"),
    ("order_status", "STRING"),

    ("event_timestamp", "TIMESTAMP"),
    ("order_date", "DATE"),

    ("sales_value", "NUMERIC"),

    ("topic", "STRING"),
    ("partition", "INT64"),
    ("offset", "INT64"),

    ("kafka_key", "STRING"),
    ("kafka_timestamp", "TIMESTAMP"),

    ("raw_payload", "STRING"),
    ("error_reason", "STRING"),

    ("processed_at", "TIMESTAMP"),
    ("spark_batch_id", "INT64")

]

COLUMN_NAMES = [
    name for name, datatype in BQ_COLUMNS
]

TABLE_SCHEMA = ",\n".join(
    f"`{name}` {datatype}"
    for name, datatype in BQ_COLUMNS
)

INSERT_COLUMNS = ", ".join(
    f"`{name}`"
    for name in COLUMN_NAMES
)

INSERT_VALUES = ", ".join(
    f"S.`{name}`"
    for name in COLUMN_NAMES
)


# ==========================================================
# 6. BIGQUERY SQL EXECUTION
# ==========================================================

def execute_sql(sql):

    job = bq_client.query(
        sql,
        location=args.bq_location
    )

    job.result()


# ==========================================================
# 7. BIGQUERY TYPE NORMALIZATION
# ==========================================================

def normalize_type(data_type):

    type_aliases = {

        "INTEGER": "INT64",
        "FLOAT": "FLOAT64",
        "BOOLEAN": "BOOL",
        "DECIMAL": "NUMERIC",
        "BIGDECIMAL": "BIGNUMERIC"

    }

    data_type = data_type.upper()

    return type_aliases.get(
        data_type,
        data_type
    )


# ==========================================================
# 8. BIGQUERY SCHEMA VALIDATION
# ==========================================================

def validate_existing_schema(
    table_name,
    existing_fields
):

    expected_names = {
        name.lower()
        for name, _ in BQ_COLUMNS
    }

    # Detect unexpected legacy columns

    unexpected_columns = sorted(
        set(existing_fields) - expected_names
    )

    if unexpected_columns:

        raise RuntimeError(
            f"Unexpected columns in {table_name}: "
            f"{unexpected_columns}"
        )


    # Validate existing column datatypes and modes

    for column_name, expected_type in BQ_COLUMNS:

        field = existing_fields.get(
            column_name.lower()
        )

        if field is None:
            continue

        actual_type = normalize_type(
            field.field_type
        )

        if actual_type != normalize_type(expected_type):

            raise TypeError(
                f"Schema mismatch in {table_name}: "
                f"{column_name} has type {actual_type}, "
                f"expected {expected_type}"
            )

        if field.mode != "NULLABLE":

            raise TypeError(
                f"Column {column_name} in {table_name} "
                f"has mode {field.mode}; "
                f"expected NULLABLE"
            )


# ==========================================================
# 9. AUTOMATIC BIGQUERY SCHEMA EVOLUTION
# ==========================================================

def ensure_table_schema(
    table_name,
    partition_column
):

    # Create table if it does not exist

    execute_sql(f"""

        CREATE TABLE IF NOT EXISTS `{table_name}`
        (
            {TABLE_SCHEMA}
        )
        PARTITION BY {partition_column}

    """)


    # Retrieve existing schema

    existing_table = bq_client.get_table(
        table_name
    )

    existing_fields = {
        field.name.lower(): field
        for field in existing_table.schema
    }

    print("\n" + "=" * 80, flush=True)

    print(f"VALIDATING TABLE : {table_name}")

    print(f"EXISTING COLUMNS : {len(existing_fields)}")

    print(f"EXPECTED COLUMNS : {len(BQ_COLUMNS)}")


    # Validate existing schema before making changes

    validate_existing_schema(
        table_name,
        existing_fields
    )


    # Identify missing columns

    missing_columns = [

        (column_name, data_type)

        for column_name, data_type in BQ_COLUMNS

        if column_name.lower()
        not in existing_fields

    ]


    # Automatically add missing columns

    for column_name, data_type in missing_columns:

        print(
            f"ADDING MISSING COLUMN: "
            f"{column_name} ({data_type})",
            flush=True
        )

        execute_sql(f"""

            ALTER TABLE `{table_name}`

            ADD COLUMN IF NOT EXISTS
            `{column_name}` {data_type}

        """)


    # Refresh the table schema after evolution

    updated_table = bq_client.get_table(
        table_name
    )

    updated_fields = {
        field.name.lower(): field
        for field in updated_table.schema
    }


    # Revalidate the complete schema

    validate_existing_schema(
        table_name,
        updated_fields
    )


    # Confirm all expected columns exist

    remaining_missing = [

        column_name

        for column_name, _ in BQ_COLUMNS

        if column_name.lower()
        not in updated_fields

    ]

    if remaining_missing:

        raise RuntimeError(
            f"Schema evolution failed for {table_name}. "
            f"Missing columns: {remaining_missing}"
        )


    print(f"COLUMNS ADDED    : {len(missing_columns)}")

    print(f"FINAL COLUMNS    : {len(updated_fields)}")

    print("SCHEMA STATUS    : SUCCESS")

    print("=" * 80, flush=True)


    # Return actual destination column order

    return [
        field.name
        for field in updated_table.schema
    ]


# ==========================================================
# 10. INITIALIZE BIGQUERY DATASET AND TABLES
# ==========================================================

def initialize_bigquery():

    global STAGING_COLUMN_ORDER

    dataset = bigquery.Dataset(DATASET_ID)

    dataset.location = args.bq_location

    bq_client.create_dataset(
        dataset,
        exists_ok=True
    )

    actual_dataset = bq_client.get_dataset(
        DATASET_ID
    )

    if (
        actual_dataset.location.lower()
        != args.bq_location.lower()
    ):

        raise RuntimeError(
            f"Dataset location mismatch: "
            f"{actual_dataset.location}"
        )

    print(
        f"BigQuery dataset ready: {DATASET_ID}",
        flush=True
    )


    # Staging table

    STAGING_COLUMN_ORDER = ensure_table_schema(

        STAGING_TABLE,

        "DATE(processed_at)"

    )


    # Final orders table

    ensure_table_schema(

        TARGET_TABLE,

        "order_date"

    )


    # Rejected records table

    ensure_table_schema(

        REJECT_TABLE,

        "DATE(processed_at)"

    )

    print(
        "\nALL BIGQUERY SCHEMAS VALIDATED SUCCESSFULLY",
        flush=True
    )


# ==========================================================
# 11. READ FROM MANAGED APACHE KAFKA
# ==========================================================

def read_kafka():

    return (

        spark.readStream

        .format("kafka")

        .option(
            "kafka.bootstrap.servers",
            args.bootstrap
        )

        .option(
            "subscribe",
            args.topic
        )

        .option(
            "startingOffsets",
            "earliest"
        )

        .option(
            "kafka.security.protocol",
            "SASL_SSL"
        )

        .option(
            "kafka.sasl.mechanism",
            "OAUTHBEARER"
        )

        .option(
            "kafka.sasl.login.callback.handler.class",
            "com.google.cloud.hosted.kafka.auth.GcpLoginCallbackHandler"
        )

        .option(
            "kafka.sasl.jaas.config",
            "org.apache.kafka.common.security.oauthbearer."
            "OAuthBearerLoginModule required;"
        )

        .option(
            "failOnDataLoss",
            "true"
        )

        .option(
            "maxOffsetsPerTrigger",
            args.max_offsets
        )

        .load()

    )


# ==========================================================
# 12. PARSE KAFKA JSON MESSAGES
# ==========================================================

def parse_kafka_messages(kafka_df):

    raw_df = kafka_df.select(

        F.col("key")
        .cast("string")
        .alias("kafka_key"),

        F.col("value")
        .cast("string")
        .alias("raw_payload"),

        F.col("topic"),

        F.col("partition")
        .cast("long")
        .alias("partition"),

        F.col("offset"),

        F.col("timestamp")
        .alias("kafka_timestamp")

    )


    parsed_df = (

        raw_df

        .withColumn(

            "order",

            F.from_json(

                F.col("raw_payload"),

                order_schema,

                {
                    "mode": "PERMISSIVE",
                    "columnNameOfCorruptRecord":
                        "_corrupt_record"
                }

            )

        )

        .select("*", "order.*")

        .drop("order")

    )

    return parsed_df


# ==========================================================
# 13. BUSINESS TRANSFORMATIONS
# ==========================================================

def transform_orders(df):

    # ------------------------------------------------------
    # Remove unnecessary whitespace
    # ------------------------------------------------------

    trim_columns = [

        "event_id",
        "order_id",
        "customer_id",
        "product_id",
        "product_name",
        "category",
        "city"

    ]

    for column in trim_columns:

        df = df.withColumn(
            column,
            F.trim(F.col(column))
        )


    # ------------------------------------------------------
    # Standardize categorical values
    # ------------------------------------------------------

    uppercase_columns = [

        "currency",
        "payment_method",
        "order_status",
        "event_type"

    ]

    for column in uppercase_columns:

        df = df.withColumn(

            column,

            F.upper(
                F.trim(F.col(column))
            )

        )


    # ------------------------------------------------------
    # City standardization and order date extraction
    # ------------------------------------------------------

    df = (

        df

        .withColumn(

            "city",

            F.initcap(F.col("city"))

        )

        .withColumn(

            "order_date",

            F.to_date(F.col("event_timestamp"))

        )

    )


    # ------------------------------------------------------
    # Calculate expected sales amount
    # ------------------------------------------------------

    expected_amount = (

        F.col("quantity").cast("decimal(10,0)")

        *

        F.col("unit_price").cast("decimal(19,0)")

    )


    # ======================================================
    # 14. DATA QUALITY VALIDATIONS
    # ======================================================

    error_reason = (

        F.when(

            F.col("_corrupt_record").isNotNull()

            | F.col("raw_payload").isNull(),

            "MALFORMED_JSON"

        )

        .when(

            F.col("event_id").isNull()

            | (F.col("event_id") == "")

            | F.col("order_id").isNull()

            | (F.col("order_id") == ""),

            "MISSING_EVENT_OR_ORDER_ID"

        )

        .when(

            ~F.coalesce(

                F.col("schema_version") == 1,

                F.lit(False)

            ),

            "INVALID_SCHEMA_VERSION"

        )

        .when(

            ~F.coalesce(

                F.col("event_type") == "ORDER_PLACED",

                F.lit(False)

            ),

            "UNSUPPORTED_EVENT_TYPE"

        )

        .when(

            F.col("event_timestamp").isNull(),

            "INVALID_TIMESTAMP"

        )

        .when(

            ~F.coalesce(

                F.col("currency") == "INR",

                F.lit(False)

            ),

            "INVALID_CURRENCY"

        )

        .when(

            F.col("quantity").isNull()

            | (F.col("quantity") <= 0),

            "INVALID_QUANTITY"

        )

        .when(

            F.col("unit_price").isNull()

            | (F.col("unit_price") < 0)

            | F.col("total_amount").isNull()

            | (F.col("total_amount") < 0),

            "INVALID_PRICE"

        )

        .when(

            F.col("total_amount").cast("decimal(30,0)")
            != expected_amount,

            "AMOUNT_MISMATCH"

        )

    )


    df = df.withColumn(

        "error_reason",

        error_reason

    )


    # Calculate sales value for valid records

    df = df.withColumn(

        "sales_value",

        F.when(

            F.col("error_reason").isNull(),

            expected_amount.cast("decimal(38,9)")

        )

    )

    return df.drop("_corrupt_record")


# ==========================================================
# 15. ALIGN SPARK SCHEMA WITH BIGQUERY
# ==========================================================

def align_bigquery_schema(df):

    spark_type_mapping = {

        "STRING": "string",

        "INT64": "long",

        "FLOAT64": "double",

        "BOOL": "boolean",

        "TIMESTAMP": "timestamp",

        "DATE": "date",

        "NUMERIC": "decimal(38,9)"

    }

    expressions = [

        F.col(column_name)

        .cast(spark_type_mapping[data_type])

        .alias(column_name)

        for column_name, data_type in BQ_COLUMNS

    ]

    aligned_df = df.select(*expressions)


    # Match the actual BigQuery destination column order

    return aligned_df.select(
        *STAGING_COLUMN_ORDER
    )


# ==========================================================
# 16. IMPROVED MICRO-BATCH PROCESSING
# ==========================================================

def process_micro_batch(batch_df, batch_id):

    global TOTAL_RECORDS
    global TOTAL_VALID_RECORDS
    global TOTAL_REJECTED_RECORDS

    batch_start = time.monotonic()


    # Add audit columns

    transformed_df = (

        batch_df

        .withColumn(

            "processed_at",

            F.current_timestamp()

        )

        .withColumn(

            "spark_batch_id",

            F.lit(batch_id).cast("long")

        )

    )


    # Align all fields with BigQuery schema

    transformed_df = align_bigquery_schema(
        transformed_df
    ).persist()


    try:

        # Calculate batch metrics in one aggregation

        metrics = transformed_df.agg(

            F.count("*").alias("total"),

            F.count("error_reason").alias("rejected")

        ).first()


        total_count = metrics["total"]

        rejected_count = metrics["rejected"]

        valid_count = total_count - rejected_count


        # Skip empty micro-batches

        if total_count == 0:

            return


        print("\n" + "=" * 90, flush=True)

        print(f"PROCESSING MICRO-BATCH : {batch_id}")

        print(
            f"PROCESSING TIME        : "
            f"{datetime.now(timezone.utc).isoformat()}"
        )

        print(f"TOTAL RECORDS          : {total_count}")

        print(f"VALID RECORDS          : {valid_count}")

        print(f"REJECTED RECORDS       : {rejected_count}")

        print(
            f"SOURCE COLUMNS         : "
            f"{len(transformed_df.columns)}"
        )

        print(
            f"DESTINATION COLUMNS    : "
            f"{len(STAGING_COLUMN_ORDER)}"
        )

        print("=" * 90, flush=True)


        # Validate dataframe column count

        if len(transformed_df.columns) != len(
            STAGING_COLUMN_ORDER
        ):

            raise RuntimeError(
                "DataFrame and BigQuery column counts "
                "do not match"
            )


        # ==================================================
        # 17. WRITE TO BIGQUERY STAGING
        # ==================================================

        (

            transformed_df.write

            .format("bigquery")

            .option(
                "table",
                STAGING_TABLE
            )

            .option(
                "writeMethod",
                "direct"
            )

            .option(
                "writeAtLeastOnce",
                "true"
            )

            # Destination modes are validated during
            # initialization. Allow non-null Spark fields
            # to be written to nullable BigQuery fields.

            .option(
                "enableModeCheckForSchemaFields",
                "false"
            )

            .mode("append")

            .save()

        )


        # Update metrics only after successful write

        TOTAL_RECORDS += total_count

        TOTAL_VALID_RECORDS += valid_count

        TOTAL_REJECTED_RECORDS += rejected_count


        execution_time = round(

            time.monotonic() - batch_start,

            2

        )

        print("BIGQUERY STAGING LOAD  : SUCCESS")

        print(f"EXECUTION TIME         : {execution_time}s")

        print("BATCH STATUS           : SUCCESS")

        print("=" * 90, flush=True)


    except Exception as error:

        print(

            f"MICRO-BATCH {batch_id} FAILED: {error}",

            flush=True

        )

        # Fail the micro-batch so it can be retried
        # using the existing Kafka checkpoint.

        raise


    finally:

        transformed_df.unpersist()


# ==========================================================
# 18. MERGE VALID AND REJECTED RECORDS
# ==========================================================

def finalize_bigquery():

    print("\n" + "=" * 90, flush=True)

    print("FINALIZING BIGQUERY TABLES")

    print("=" * 90, flush=True)


    merge_sql = f"""

        BEGIN TRANSACTION;


        -- Merge valid events without duplicates

        MERGE `{TARGET_TABLE}` AS T

        USING (

            SELECT *

            FROM `{STAGING_TABLE}`

            WHERE error_reason IS NULL

              AND event_id IS NOT NULL

              AND TRIM(event_id) != ''

            QUALIFY ROW_NUMBER() OVER (

                PARTITION BY event_id

                ORDER BY
                    processed_at DESC,
                    topic,
                    `partition`,
                    `offset`

            ) = 1

        ) AS S

        ON T.event_id = S.event_id

        WHEN NOT MATCHED THEN

            INSERT ({INSERT_COLUMNS})

            VALUES ({INSERT_VALUES});


        -- Merge rejected records without duplicates

        MERGE `{REJECT_TABLE}` AS T

        USING (

            SELECT *

            FROM `{STAGING_TABLE}`

            WHERE error_reason IS NOT NULL

              AND topic IS NOT NULL

              AND `partition` IS NOT NULL

              AND `offset` IS NOT NULL

            QUALIFY ROW_NUMBER() OVER (

                PARTITION BY
                    topic,
                    `partition`,
                    `offset`

                ORDER BY processed_at DESC

            ) = 1

        ) AS S

        ON T.topic = S.topic

        AND T.`partition` = S.`partition`

        AND T.`offset` = S.`offset`

        WHEN NOT MATCHED THEN

            INSERT ({INSERT_COLUMNS})

            VALUES ({INSERT_VALUES});


        COMMIT TRANSACTION;

    """


    execute_sql(merge_sql)


    print(

        "VALID ORDERS MERGE     : SUCCESS",

        flush=True

    )

    print(

        "REJECTED RECORDS MERGE : SUCCESS",

        flush=True

    )


# ==========================================================
# 19. MAIN APPLICATION
# ==========================================================

def main():

    query = None

    application_start = time.monotonic()

    try:

        print("\n" + "=" * 90, flush=True)

        print("RETAILSTREAM 360 - KAFKA TO BIGQUERY")

        print("=" * 90)

        print(f"PROJECT ID        : {args.project}")

        print(f"KAFKA TOPIC       : {args.topic}")

        print(f"TARGET TABLE      : {TARGET_TABLE}")

        print(f"STAGING TABLE     : {STAGING_TABLE}")

        print(f"REJECT TABLE      : {REJECT_TABLE}")

        print(f"RUN DURATION      : {args.run_seconds}s")

        print(f"POLL INTERVAL     : {args.poll_seconds}s")

        print(f"MAX OFFSETS       : {args.max_offsets}")

        print(f"EXPECTED COLUMNS  : {len(BQ_COLUMNS)}")

        print(f"CHECKPOINT        : {args.checkpoint}")

        print("=" * 90, flush=True)


        # --------------------------------------------------
        # Initialize and evolve BigQuery schemas
        # BEFORE consuming any Kafka records
        # --------------------------------------------------

        initialize_bigquery()


        # --------------------------------------------------
        # Initialize Kafka and business transformations
        # --------------------------------------------------

        kafka_df = read_kafka()

        parsed_df = parse_kafka_messages(
            kafka_df
        )

        orders_df = transform_orders(
            parsed_df
        )


        # ==================================================
        # 20. FIVE-MINUTE PROCESSING WINDOW
        # ==================================================

        deadline = time.monotonic() + args.run_seconds

        snapshot_count = 0

        print(

            "\nKAFKA PROCESSING WINDOW STARTED",

            flush=True

        )


        while True:

            final_snapshot = (

                time.monotonic() >= deadline

            )

            snapshot_count += 1


            query = (

                orders_df.writeStream

                .queryName(
                    "retailstream_kafka_to_bigquery"
                )

                .outputMode(
                    "append"
                )

                .foreachBatch(
                    process_micro_batch
                )

                .option(
                    "checkpointLocation",
                    args.checkpoint
                )

                .trigger(
                    availableNow=True
                )

                .start()

            )


            # Finish processing all available offsets
            # in this snapshot before stopping.

            query.awaitTermination()

            query = None


            # Exit after the final snapshot

            if final_snapshot:

                break


            remaining_seconds = (

                deadline - time.monotonic()

            )


            # Wait for additional Kafka messages

            if remaining_seconds > 0:

                time.sleep(

                    min(

                        args.poll_seconds,

                        remaining_seconds

                    )

                )


        # ==================================================
        # 21. FINAL BIGQUERY MERGE
        # ==================================================

        print(

            "\nFIVE-MINUTE PROCESSING WINDOW COMPLETED",

            flush=True

        )

        finalize_bigquery()


        # ==================================================
        # 22. APPLICATION EXECUTION SUMMARY
        # ==================================================

        application_duration = round(

            time.monotonic() - application_start,

            2

        )

        print("\n" + "=" * 90, flush=True)

        print("RETAILSTREAM PIPELINE EXECUTION SUMMARY")

        print("=" * 90)

        print(

            f"SNAPSHOTS PROCESSED    : {snapshot_count}"

        )

        print(

            f"TOTAL RECORDS READ     : {TOTAL_RECORDS}"

        )

        print(

            f"TOTAL VALID RECORDS    : {TOTAL_VALID_RECORDS}"

        )

        print(

            f"TOTAL REJECTED RECORDS : {TOTAL_REJECTED_RECORDS}"

        )

        print(

            f"APPLICATION DURATION   : {application_duration}s"

        )

        print("BIGQUERY LOAD STATUS   : SUCCESS")

        print("PIPELINE STATUS        : SUCCESS")

        print("=" * 90, flush=True)


    except Exception as error:

        print(

            f"\nPIPELINE FAILED: {error}",

            flush=True

        )

        raise


    finally:

        # ==================================================
        # 23. GRACEFUL SHUTDOWN
        # ==================================================

        try:

            if query is not None and query.isActive:

                query.stop()

        finally:

            spark.stop()

            print(

                "SPARK SESSION STOPPED SUCCESSFULLY",

                flush=True

            )


# ==========================================================
# 24. APPLICATION ENTRY POINT
# ==========================================================

if __name__ == "__main__":

    main()
