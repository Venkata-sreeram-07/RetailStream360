
import random
import uuid
import requests
import pendulum
import google.auth

from datetime import datetime, date, timedelta
from decimal import Decimal

from google.auth import impersonated_credentials
from google.auth.transport.requests import Request
from google.oauth2 import id_token
from google.cloud import bigquery
from google.cloud.dataproc_v1 import Batch
from googleapiclient.discovery import build

from airflow import DAG
from airflow.models import Variable
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

from airflow.providers.google.cloud.hooks.gcs import GCSHook

from airflow.providers.google.cloud.operators.dataproc import (
    DataprocCreateBatchOperator
)


# ==========================================================
# 1. GCP CONFIGURATION
# ==========================================================

PROJECT_ID = "helpful-cosine-398010"

REGION = "us-central1"

BQ_LOCATION = "us-central1"

BUCKET = "kafka-dataproc-sreeram"

DATASET = "retailstream_360"

RUNTIME_VERSION = "2.3"

GCP_CONN_ID = "google_cloud_default"

DATAPROC_SERVICE_ACCOUNT = (
    "797889404041-compute@developer.gserviceaccount.com"
)

SUBNET_URI = (
    f"projects/{PROJECT_ID}/regions/"
    f"{REGION}/subnetworks/default"
)


# ==========================================================
# 2. CLOUD RUN PRODUCER CONFIGURATION
# ==========================================================

CLOUD_RUN_URL = (
    "https://publlish-kafka-messages-"
    "797889404041.us-central1.run.app"
)

MIN_MESSAGES = 1

MAX_MESSAGES = 100


# ==========================================================
# 3. DATAPROC CONFIGURATION
# ==========================================================

SCRIPT_URI = (
    f"gs://{BUCKET}/scripts/kafka_orders_to_bq.py"
)

CHECKPOINT_PATH = (
    f"gs://{BUCKET}/checkpoints/kafka_orders_to_bq/"
)

JAR_PREFIX = "jars-v2/"

RUN_SECONDS = 300

POLL_SECONDS = 30

MAX_OFFSETS = 10000


# ==========================================================
# 4. GOOGLE SHEETS CONFIGURATION
# ==========================================================

SPREADSHEET_ID = (
    "1VgBEm7DIqAPe1JTYPhOwSg2re35vy7FIcxXBmViGM1w"
)

SHEETS_SCOPE = (
    "https://www.googleapis.com/auth/spreadsheets"
)

CLOUD_SCOPE = (
    "https://www.googleapis.com/auth/cloud-platform"
)

SHEET_WRITE_BATCH_SIZE = 1000


# ==========================================================
# 5. BIGQUERY EXPORT QUERY
# ==========================================================

EXPORT_QUERY = f"""

    SELECT

        event_id,
        order_id,
        product_name,
        category,
        quantity,
        unit_price,
        total_amount,
        currency,
        city,
        payment_method,
        order_status,
        order_date,
        event_timestamp

    FROM `{PROJECT_ID}.{DATASET}.orders`

    ORDER BY event_timestamp DESC, event_id

"""


# ==========================================================
# 6. TASK FUNCTION - PUBLISH KAFKA MESSAGES
# ==========================================================

def publish_messages(**context):

    # Allow manual count override through Airflow DAG config
    dag_run = context.get("dag_run")

    conf = dag_run.conf if dag_run else {}

    conf = conf or {}

    requested_count = conf.get("count")

    if requested_count is None:

        message_count = random.randint(
            MIN_MESSAGES,
            MAX_MESSAGES
        )

    else:

        if (
            isinstance(requested_count, bool)
            or not isinstance(requested_count, int)
        ):
            raise ValueError(
                "Message count must be an integer"
            )

        message_count = requested_count


    if not MIN_MESSAGES <= message_count <= MAX_MESSAGES:

        raise ValueError(
            "Message count must be between 1 and 100"
        )


    print("\n" + "=" * 80)

    print("CLOUD RUN KAFKA PRODUCER")

    print("=" * 80)

    print(f"Cloud Run URL      : {CLOUD_RUN_URL}")

    print(f"Requested messages : {message_count}")


    # ------------------------------------------------------
    # Generate Google identity token using Composer identity
    # ------------------------------------------------------

    auth_request = Request()

    token = id_token.fetch_id_token(

        auth_request,

        CLOUD_RUN_URL

    )


    headers = {

        "Authorization": f"Bearer {token}",

        "Content-Type": "application/json"

    }


    payload = {

        "count": message_count

    }


    # ------------------------------------------------------
    # Invoke existing Cloud Run producer
    # ------------------------------------------------------

    response = requests.post(

        CLOUD_RUN_URL,

        headers=headers,

        json=payload,

        timeout=(10, 120)

    )

    response.raise_for_status()

    result = response.json()


    if not isinstance(result, dict):

        raise RuntimeError(
            "Unexpected Cloud Run response format"
        )


    # ------------------------------------------------------
    # Validate producer response
    # ------------------------------------------------------

    published_count = None

    possible_count_fields = [

        "published",
        "published_messages",
        "published_count",
        "messages_published",
        "successful",
        "success_count"

    ]

    for field in possible_count_fields:

        value = result.get(field)

        if isinstance(value, int) and not isinstance(value, bool):

            published_count = value

            break


    if published_count is None:

        raise RuntimeError(

            "Unable to verify the published message count. "
            f"Response fields: {list(result.keys())}"

        )


    if published_count != message_count:

        raise RuntimeError(

            f"Requested {message_count} messages, "
            f"but published {published_count}"

        )


    for field in [

        "failed",
        "failed_messages",
        "failed_count"

    ]:

        value = result.get(field)

        if isinstance(value, int) and value > 0:

            raise RuntimeError(
                f"Producer reported {value} failures"
            )


    print(f"HTTP STATUS        : {response.status_code}")

    print(f"PUBLISHED MESSAGES : {published_count}")

    print("KAFKA PUBLISH STATUS: SUCCESS")

    print("=" * 80)


    return {

        "requested": message_count,

        "published": published_count

    }


# ==========================================================
# 7. CUSTOM DATAPROC OPERATOR
# ==========================================================

class RetailStreamDataprocOperator(
    DataprocCreateBatchOperator
):

    def pre_execute(self, context):

        # --------------------------------------------------
        # Automatically discover Kafka dependency JARs
        # --------------------------------------------------

        gcs_hook = GCSHook(
            gcp_conn_id=GCP_CONN_ID
        )

        objects = gcs_hook.list(

            bucket_name=BUCKET,

            prefix=JAR_PREFIX

        )

        jars = sorted(

            f"gs://{BUCKET}/{obj}"

            for obj in objects

            if obj.endswith(".jar")

        )


        if not jars:

            raise ValueError(

                f"No JAR files found in "
                f"gs://{BUCKET}/{JAR_PREFIX}"

            )


        # --------------------------------------------------
        # Build Dataproc configuration after rendering
        # --------------------------------------------------

        self.batch = {

            "pyspark_batch": {

                "main_python_file_uri": SCRIPT_URI,

                "jar_file_uris": jars,

                "args": [

                    f"--project={PROJECT_ID}",

                    f"--dataset={DATASET}",

                    "--table=orders",

                    "--staging-table=orders_stg",

                    "--reject-table=orders_rejects",

                    f"--bq-location={BQ_LOCATION}",

                    f"--checkpoint={CHECKPOINT_PATH}",

                    f"--run-seconds={RUN_SECONDS}",

                    f"--poll-seconds={POLL_SECONDS}",

                    f"--max-offsets={MAX_OFFSETS}"

                ]

            },


            # Retain runtime as a string
            # No unsupported Spark properties

            "runtime_config": {

                "version": str(RUNTIME_VERSION)

            },


            "environment_config": {

                "execution_config": {

                    "subnetwork_uri": SUBNET_URI,

                    "service_account":
                        DATAPROC_SERVICE_ACCOUNT,

                    # Emergency workload timeout
                    "ttl": {

                        "seconds": 1800

                    }

                }

            },


            "labels": {

                "app": "retailstream-orders"

            }

        }


        # --------------------------------------------------
        # Validate protobuf request before API submission
        # --------------------------------------------------

        validated_batch = Batch(self.batch)


        self.log.info("=" * 80)

        self.log.info(
            "RETAILSTREAM DATAPROC CONFIGURATION"
        )

        self.log.info(
            "Project: %s", PROJECT_ID
        )

        self.log.info(
            "Region: %s", REGION
        )

        self.log.info(
            "Runtime: %s",
            validated_batch.runtime_config.version
        )

        self.log.info(
            "Runtime type: %s",
            type(
                validated_batch.runtime_config.version
            ).__name__
        )

        self.log.info(
            "Total JAR files: %s", len(jars)
        )

        self.log.info(
            "Processing duration: %s seconds",
            RUN_SECONDS
        )

        self.log.info(
            "Checkpoint: %s",
            CHECKPOINT_PATH
        )

        self.log.info(
            "Protobuf validation: SUCCESS"
        )

        self.log.info("=" * 80)


        super().pre_execute(context)


# ==========================================================
# 8. GOOGLE SHEETS AUTHENTICATION
# ==========================================================

def get_sheets_service():

    # Optional dedicated service account for Sheets access

    sheets_service_account = Variable.get(

        "retailstream_sheets_service_account",

        default_var=""

    ).strip()


    if sheets_service_account:

        source_credentials, _ = google.auth.default(

            scopes=[CLOUD_SCOPE]

        )

        credentials = impersonated_credentials.Credentials(

            source_credentials=source_credentials,

            target_principal=sheets_service_account,

            target_scopes=[SHEETS_SCOPE],

            lifetime=1800

        )

    else:

        # Use Composer's existing service account

        credentials, _ = google.auth.default(

            scopes=[SHEETS_SCOPE]

        )


    return build(

        "sheets",

        "v4",

        credentials=credentials,

        cache_discovery=False

    )


# ==========================================================
# 9. CONVERT BIGQUERY VALUES FOR GOOGLE SHEETS
# ==========================================================

def convert_sheet_value(value):

    if value is None:

        return ""


    if isinstance(value, datetime):

        return value.isoformat()


    if isinstance(value, date):

        return value.isoformat()


    if isinstance(value, Decimal):

        return float(value)


    if isinstance(value, (str, int, float, bool)):

        return value


    return str(value)


# ==========================================================
# 10. GOOGLE SHEETS HELPER FUNCTIONS
# ==========================================================

def quote_sheet_name(sheet_name):

    escaped = sheet_name.replace("'", "''")

    return f"'{escaped}'"


def column_letter(column_number):

    result = ""

    while column_number:

        column_number, remainder = divmod(
            column_number - 1,
            26
        )

        result = chr(65 + remainder) + result

    return result


# ==========================================================
# 11. EXPORT BIGQUERY DATA TO GOOGLE SHEETS
# ==========================================================

def export_bigquery_to_sheets():

    print("\n" + "=" * 80)

    print("BIGQUERY TO GOOGLE SHEETS EXPORT")

    print("=" * 80)


    # ------------------------------------------------------
    # Execute BigQuery export query
    # ------------------------------------------------------

    credentials, _ = google.auth.default(

        scopes=[CLOUD_SCOPE]

    )

    bq_client = bigquery.Client(

        project=PROJECT_ID,

        credentials=credentials,

        location=BQ_LOCATION

    )


    query_job = bq_client.query(

        EXPORT_QUERY,

        location=BQ_LOCATION

    )


    query_result = query_job.result(

        page_size=SHEET_WRITE_BATCH_SIZE

    )


    headers = [

        field.name

        for field in query_result.schema

    ]

    total_rows = query_result.total_rows

    total_columns = len(headers)

    required_rows = total_rows + 1


    print(f"BigQuery job ID : {query_job.job_id}")

    print(f"Records fetched : {total_rows}")

    print(f"Total columns   : {total_columns}")


    # ------------------------------------------------------
    # Initialize Google Sheets API
    # ------------------------------------------------------

    service = get_sheets_service()

    spreadsheets = service.spreadsheets()


    metadata = spreadsheets.get(

        spreadsheetId=SPREADSHEET_ID,

        fields=(
            "spreadsheetId,"
            "properties(title),"
            "sheets(properties("
            "sheetId,title,hidden,sheetType,"
            "gridProperties(rowCount,columnCount)))"
        )

    ).execute(num_retries=3)


    available_sheets = [

        sheet["properties"]

        for sheet in metadata.get("sheets", [])

        if sheet["properties"].get(
            "sheetType", "GRID"
        ) == "GRID"

        and not sheet["properties"].get(
            "hidden", False
        )

    ]


    # ------------------------------------------------------
    # Identify the existing Tableau-linked worksheet
    # ------------------------------------------------------

    configured_sheet_name = Variable.get(

        "retailstream_sheet_tab",

        default_var=""

    ).strip()


    if configured_sheet_name:

        target_sheet = next(

            (

                sheet for sheet in available_sheets

                if sheet["title"] == configured_sheet_name

            ),

            None

        )

        if target_sheet is None:

            raise ValueError(

                f"Worksheet '{configured_sheet_name}' "
                "was not found"

            )

    else:

        if len(available_sheets) != 1:

            raise ValueError(

                "Multiple worksheets found. Configure the "
                "Airflow variable retailstream_sheet_tab "
                "with the Tableau-linked worksheet name."

            )

        target_sheet = available_sheets[0]


    target_sheet_id = target_sheet["sheetId"]

    target_sheet_name = target_sheet["title"]

    target_grid = target_sheet["gridProperties"]


    print(

        f"Spreadsheet     : "
        f"{metadata['properties']['title']}"

    )

    print(f"Worksheet       : {target_sheet_name}")


    # ------------------------------------------------------
    # Protect Tableau's existing column structure
    # ------------------------------------------------------

    existing_header_response = spreadsheets.values().get(

        spreadsheetId=SPREADSHEET_ID,

        range=f"{quote_sheet_name(target_sheet_name)}!1:1"

    ).execute(num_retries=3)


    existing_rows = existing_header_response.get(

        "values", []

    )

    existing_headers = (

        existing_rows[0]

        if existing_rows else []

    )


    if existing_headers and existing_headers != headers:

        raise RuntimeError(

            "Existing worksheet headers do not match the "
            "BigQuery export schema. Update EXPORT_QUERY "
            "to match the Tableau data source exactly. "
            f"Existing: {existing_headers}. "
            f"Expected: {headers}"

        )


    # ------------------------------------------------------
    # Check Google Sheets capacity
    # ------------------------------------------------------

    target_row_count = max(

        target_grid["rowCount"],

        required_rows

    )

    target_column_count = max(

        target_grid["columnCount"],

        total_columns

    )


    current_cells = sum(

        sheet["properties"]["gridProperties"]["rowCount"]

        * sheet["properties"]["gridProperties"]["columnCount"]

        for sheet in metadata.get("sheets", [])

        if "gridProperties" in sheet["properties"]

    )


    additional_target_cells = (

        target_row_count * target_column_count

        -

        target_grid["rowCount"]
        * target_grid["columnCount"]

    )


    temporary_cells = required_rows * total_columns


    if (

        current_cells

        + additional_target_cells

        + temporary_cells

        > 10000000

    ):

        raise RuntimeError(

            "Export would exceed Google Sheets' "
            "10-million-cell spreadsheet limit"

        )


    # ------------------------------------------------------
    # Create temporary hidden worksheet
    #
    # Existing Tableau worksheet stays untouched until
    # the complete BigQuery export has succeeded.
    # ------------------------------------------------------

    temporary_sheet_name = (

        "_retailstream_export_"

        + uuid.uuid4().hex[:12]

    )

    temporary_sheet_id = None


    try:

        temporary_response = spreadsheets.batchUpdate(

            spreadsheetId=SPREADSHEET_ID,

            body={

                "requests": [

                    {

                        "addSheet": {

                            "properties": {

                                "title": temporary_sheet_name,

                                "hidden": True,

                                "gridProperties": {

                                    "rowCount": required_rows,

                                    "columnCount": total_columns

                                }

                            }

                        }

                    }

                ]

            }

        ).execute()


        temporary_sheet_id = (

            temporary_response["replies"][0]

            ["addSheet"]["properties"]["sheetId"]

        )


        last_column = column_letter(
            total_columns
        )

        temporary_range = quote_sheet_name(
            temporary_sheet_name
        )


        # --------------------------------------------------
        # Write column headers
        # --------------------------------------------------

        spreadsheets.values().update(

            spreadsheetId=SPREADSHEET_ID,

            range=f"{temporary_range}!A1:{last_column}1",

            valueInputOption="RAW",

            body={

                "values": [headers]

            }

        ).execute(num_retries=3)


        # --------------------------------------------------
        # Write BigQuery records in batches of 1000
        # --------------------------------------------------

        row_number = 2

        exported_rows = 0

        values = []


        def write_rows(batch_values, start_row):

            end_row = (

                start_row

                + len(batch_values)

                - 1

            )

            spreadsheets.values().update(

                spreadsheetId=SPREADSHEET_ID,

                range=(

                    f"{temporary_range}!"

                    f"A{start_row}:"

                    f"{last_column}{end_row}"

                ),

                valueInputOption="RAW",

                body={

                    "values": batch_values

                }

            ).execute(num_retries=3)


        for row in query_result:

            values.append([

                convert_sheet_value(row[column])

                for column in headers

            ])


            if len(values) >= SHEET_WRITE_BATCH_SIZE:

                write_rows(
                    values,
                    row_number
                )

                row_number += len(values)

                exported_rows += len(values)

                print(

                    f"Exported {exported_rows} "
                    f"of {total_rows} records"

                )

                values = []


        # Write remaining records

        if values:

            write_rows(
                values,
                row_number
            )

            exported_rows += len(values)


        if exported_rows != total_rows:

            raise RuntimeError(

                f"Expected {total_rows} records, "
                f"but exported {exported_rows}"

            )


        # ==================================================
        # 12. ATOMICALLY REFRESH THE TABLEAU WORKSHEET
        # ==================================================

        update_requests = []


        # Expand the existing worksheet if required

        if (

            target_row_count != target_grid["rowCount"]

            or target_column_count
            != target_grid["columnCount"]

        ):

            update_requests.append({

                "updateSheetProperties": {

                    "properties": {

                        "sheetId": target_sheet_id,

                        "gridProperties": {

                            "rowCount": target_row_count,

                            "columnCount": target_column_count

                        }

                    },

                    "fields": (

                        "gridProperties.rowCount,"

                        "gridProperties.columnCount"

                    )

                }

            })


        # Clear only the exported data columns
        # Keep worksheet identity and formatting intact

        update_requests.append({

            "updateCells": {

                "range": {

                    "sheetId": target_sheet_id,

                    "startRowIndex": 0,

                    "endRowIndex": target_row_count,

                    "startColumnIndex": 0,

                    "endColumnIndex": total_columns

                },

                "fields": "userEnteredValue"

            }

        })


        # Copy complete data from temporary worksheet
        # into the existing Tableau-linked worksheet

        update_requests.append({

            "copyPaste": {

                "source": {

                    "sheetId": temporary_sheet_id,

                    "startRowIndex": 0,

                    "endRowIndex": required_rows,

                    "startColumnIndex": 0,

                    "endColumnIndex": total_columns

                },

                "destination": {

                    "sheetId": target_sheet_id,

                    "startRowIndex": 0,

                    "endRowIndex": required_rows,

                    "startColumnIndex": 0,

                    "endColumnIndex": total_columns

                },

                "pasteType": "PASTE_VALUES",

                "pasteOrientation": "NORMAL"

            }

        })


        # Remove temporary worksheet

        update_requests.append({

            "deleteSheet": {

                "sheetId": temporary_sheet_id

            }

        })


        # Execute all final updates atomically

        spreadsheets.batchUpdate(

            spreadsheetId=SPREADSHEET_ID,

            body={

                "requests": update_requests

            }

        ).execute()


        temporary_sheet_id = None


        # --------------------------------------------------
        # Final export summary
        # --------------------------------------------------

        print("\n" + "=" * 80)

        print("GOOGLE SHEETS EXPORT SUMMARY")

        print("=" * 80)

        print(f"BIGQUERY RECORDS : {total_rows}")

        print(f"EXPORTED RECORDS : {exported_rows}")

        print(f"TOTAL COLUMNS    : {total_columns}")

        print(f"WORKSHEET        : {target_sheet_name}")

        print("EXPORT STATUS    : SUCCESS")

        print(

            "SPREADSHEET URL  : "

            f"https://docs.google.com/spreadsheets/d/"

            f"{SPREADSHEET_ID}/edit"

        )

        print("=" * 80)


        return {

            "exported_rows": exported_rows,

            "worksheet": target_sheet_name,

            "bigquery_job_id": query_job.job_id

        }


    finally:

        # Clean up temporary worksheet if export fails

        if temporary_sheet_id is not None:

            try:

                spreadsheets.batchUpdate(

                    spreadsheetId=SPREADSHEET_ID,

                    body={

                        "requests": [

                            {

                                "deleteSheet": {

                                    "sheetId":
                                        temporary_sheet_id

                                }

                            }

                        ]

                    }

                ).execute()

            except Exception as cleanup_error:

                print(

                    "Temporary worksheet cleanup failed: "

                    f"{cleanup_error}"

                )


# ==========================================================
# 13. AIRFLOW DAG CONFIGURATION
# ==========================================================

default_args = {

    "owner": "data-engineering",

    "retries": 0,

    "retry_delay": timedelta(minutes=2)

}


with DAG(

    dag_id="kafka_to_bq_streaming_orchestrator",

    description=(

        "Cloud Run Kafka producer, "
        "Dataproc transformations, BigQuery loading "
        "and Google Sheets dashboard refresh"

    ),

    default_args=default_args,

    start_date=pendulum.datetime(

        2026, 12, 14,

        tz="Asia/Kolkata"

    ),

    schedule="*/10 * * * *",

    catchup=False,

    max_active_runs=1,

    # Prevent runtime version from becoming a float
    render_template_as_native_obj=False,

    tags=[

        "retailstream",

        "cloud-run",

        "kafka",

        "dataproc",

        "bigquery",

        "google-sheets",

        "tableau"

    ]

) as dag:


    # ======================================================
    # TASK 1 - START PIPELINE
    # ======================================================

    start_pipeline = EmptyOperator(

        task_id="start_pipeline"

    )


    # ======================================================
    # TASK 2 - PUBLISH MESSAGES TO KAFKA
    # ======================================================

    publish_kafka_messages = PythonOperator(

        task_id="publish_kafka_messages",

        python_callable=publish_messages,

        execution_timeout=timedelta(minutes=3),

        # Avoid publishing duplicate messages
        # through automatic retries
        retries=0

    )


    # ======================================================
    # TASK 3 - DATAPROC TRANSFORMATIONS AND BIGQUERY LOAD
    # ======================================================

    trigger_dataproc = RetailStreamDataprocOperator(

        task_id="trigger_dataproc",

        project_id=PROJECT_ID,

        region=REGION,

        batch={},

        batch_id=(

            "retailstream-orders-"

            "{{ ts_nodash | lower }}"

            "-t{{ ti.try_number }}"

        ),

        gcp_conn_id=GCP_CONN_ID,

        asynchronous=False,

        deferrable=True,

        polling_interval_seconds=15,

        execution_timeout=timedelta(minutes=40),

        retries=0

    )


    # ======================================================
    # TASK 4 - EXPORT BIGQUERY DATA TO GOOGLE SHEETS
    # ======================================================

    export_bq_to_google_sheets = PythonOperator(

        task_id="export_bq_to_google_sheets",

        python_callable=export_bigquery_to_sheets,

        execution_timeout=timedelta(minutes=15),

        retries=1,

        retry_delay=timedelta(minutes=1)

    )


    # ======================================================
    # TASK 5 - END PIPELINE
    # ======================================================

    end_pipeline = EmptyOperator(

        task_id="end_pipeline"

    )


    # ======================================================
    # 14. TASK DEPENDENCIES
    # ======================================================

    (

        start_pipeline

        >> publish_kafka_messages

        >> trigger_dataproc

        >> export_bq_to_google_sheets

        >> end_pipeline

    )
