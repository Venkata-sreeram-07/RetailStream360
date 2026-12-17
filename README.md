<div align="center">

# RetailStream 360

### Enterprise Streaming Data & Sales Analytics Platform

**From commerce events to actionable business intelligence on Google Cloud.**

![Google Cloud](https://img.shields.io/badge/Google_Cloud-4285F4?style=flat-square&logo=googlecloud&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-231F20?style=flat-square&logo=apachekafka&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache_Spark-E25A1C?style=flat-square&logo=apachespark&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache_Airflow-017CEE?style=flat-square&logo=apacheairflow&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?style=flat-square&logo=python&logoColor=white)
![BigQuery](https://img.shields.io/badge/BigQuery-4285F4?style=flat-square&logo=googlebigquery&logoColor=white)
![Tableau](https://img.shields.io/badge/Tableau_Cloud-1673B1?style=flat-square&logo=tableau&logoColor=white)
![Status](https://img.shields.io/badge/Status-POC_%7C_Production_Design-0D9488?style=flat-square)

[Architecture](#architecture) · [Getting started](#getting-started) · [IAM](#identity-and-access) · [Analytics](#analytics-and-dashboards) · [Operations](#operations) · [Documentation](#documentation)

</div>

---

## Overview

RetailStream 360 is an end-to-end reference platform for ingesting e-commerce order events, processing them with Apache Spark Structured Streaming, and delivering analytics through BigQuery and Tableau Cloud. It combines managed cloud services, event-driven ingestion, bounded streaming execution and workflow orchestration.

The project demonstrates how a small proof of concept can evolve into an organizational data platform with repeatable deployments, controlled access, observable processing and reliable analytical datasets.

> [!NOTE]
> This repository documents a POC baseline and a **production-oriented target design**, not a certified production deployment. The reference pipeline runs scheduled, bounded Spark windows; dashboard freshness depends on scheduling, backlog, processing and BI refresh. No measured latency, throughput or availability SLA is claimed.

## Architecture

<div align="center">
  <img src="docs/architecture.png" alt="RetailStream 360 enterprise GCP architecture: Cloud Composer orchestrates Cloud Run and Dataproc; order events flow via managed Kafka and Spark into BigQuery and Tableau Cloud, with Cloud Storage for state and optional archives." width="100%" />
  <br />
  <sub>Target architecture · Solid arrows: data flow · Dashed arrows: orchestration or optional POC route</sub>
</div>

### Platform layers

| Layer | Technology | Responsibility |
| :--- | :--- | :--- |
| Event generation | Cloud Run | Authenticated HTTP endpoint; publishes synthetic order events |
| Streaming ingestion | Managed Service for Apache Kafka | Partitioned event transport and buffering |
| Processing | Dataproc Serverless / PySpark | Parse, validate, enrich and write micro-batches |
| Storage and recovery | Cloud Storage | Versioned JARs, scripts and persistent checkpoints; archive/replay is a target capability |
| Data warehouse | BigQuery | Accepted events, rejected events and analytical views |
| Orchestration | Cloud Composer / Airflow | Scheduled execution, overlap prevention and batch monitoring |
| Visualization | Tableau Cloud | Sales intelligence and pipeline observability |
| Optional POC bridge | Google Sheets | Reporting intermediate; requires a separately configured synchronization job |

### Event lifecycle

```mermaid
flowchart LR
    A[Order event] --> B[Cloud Run API]
    B --> C[Managed Kafka]
    C --> D[Spark Structured Streaming]
    D --> E{Validate event}
    E -->|Valid| F[BigQuery orders]
    E -->|Invalid| G[BigQuery orders_rejects]
    F --> H[Current-order view]
    F --> I[Pipeline events view]
    G --> I
    H --> J[Tableau Cloud]
    I --> J
    D -. Checkpoint .-> K[Cloud Storage]
    L[Cloud Composer] -. Schedule .-> B
    L -. Submit and monitor .-> D
    classDef source fill:#E8F0FE,stroke:#4285F4,color:#17365D;
    classDef good fill:#E6F4EA,stroke:#188038,color:#174B27;
    classDef bad fill:#FCE8E6,stroke:#D93025,color:#8B1A15;
    class A,B,C,D,L,K source;
    class F,H,I,J good;
    class G bad;
```

### Key engineering capabilities

- **Authenticated ingestion:** Cloud Run invokes Kafka over SASL/OAUTHBEARER and TLS using workload credentials.
- **Schema validation:** separate accepted and invalid records while retaining Kafka metadata.
- **Replay-aware writes:** persistent Spark checkpoints and BigQuery MERGE on topic, partition and offset.
- **Managed orchestration:** bounded batches, one active DAG run, active-batch guard and execution timeouts.
- **Reproducible dependencies:** Maven-resolved Kafka connector and authentication libraries stored under a versioned GCS prefix.
- **Business and operational reporting:** current-order views and event-level telemetry, with distinct reporting semantics.

## Repository structure

```text
RetailStream360/
├── README.md
├── producer/
│   ├── main.py                         # Cloud Run HTTP producer
│   ├── tokenprovider.py                # Kafka OAuth token provider
│   └── requirements.txt
├── spark/
│   └── kafka_orders_to_bq.py            # Structured Streaming consumer
├── airflow/
│   └── kafka_orders_streaming_dag.py    # Composer orchestration
├── sql/
│   ├── schema.sql                      # Dataset tables
│   ├── reporting_views.sql             # Sales and telemetry views
│   └── checks.sql                      # Validation queries
├── dependencies/
│   ├── pom.xml                         # Maven coordinates
│   └── resolve_jars.sh                 # Dependency resolution / upload
├── commands/
│   ├── 10_environment.sh
│   ├── 11_setup.sh
│   ├── 12_setup.sh
│   ├── 13_setup.sh
│   └── 14_setup.sh
└── docs/
    ├── architecture.png
    └── RetailStream_360_Enterprise_Implementation_Guide.pdf
```

## Technology stack

| Component | Reference configuration |
| :--- | :--- |
| Cloud Run | Python 3.11 source deployment; HTTP function `publish_orders` |
| Kafka | Topic `order_details`; key = `order_id` |
| Dataproc Serverless | Runtime 2.3 baseline; verify availability before provisioning |
| Spark / Scala | Spark 3.5.3 / Scala 2.13 baseline |
| BigQuery | Direct connector write to staging; SQL MERGE into targets |
| Airflow | Google provider hooks/operators; verify environment compatibility |
| Tableau | Browser-based authoring; BigQuery recommended for production |

## Getting started

> [!IMPORTANT]
> The accompanying reference source contains environment-specific POC identifiers. Replace project IDs, bucket names, bootstrap addresses, Cloud Run URLs and service-account values before deploying to another environment. Keep the original internal PDF and unredacted source out of public repositories. Never commit credentials or private keys.

### 1. Prerequisites and configuration

Use a GCP project with billing enabled, Cloud Shell or a configured Google Cloud CLI, Python, Maven/JDK, a Kafka cluster, a Composer environment and access to Tableau Cloud. Reserve a regional VPC subnet that can reach Kafka and the required Google APIs.

Run the following with an approved provisioning identity. Substitute your actual values first.

```bash
export PROJECT="YOUR_PROJECT_ID"
export REGION="us-central1"
export BUCKET="YOUR_GLOBALLY_UNIQUE_BUCKET"
export DATASET="retailstream_360"
export CLUSTER="YOUR_KAFKA_CLUSTER"
export TOPIC="order_details"
export RUN_SERVICE="YOUR_CLOUD_RUN_SERVICE"
export COMPOSER_ENV="YOUR_COMPOSER_ENVIRONMENT"
export RUN_SA="retail-producer@$PROJECT.iam.gserviceaccount.com"
export SPARK_SA="retail-spark@$PROJECT.iam.gserviceaccount.com"
export COMPOSER_SA="YOUR_COMPOSER_ENVIRONMENT_SERVICE_ACCOUNT"
export BOOTSTRAP="YOUR_MANAGED_KAFKA_BOOTSTRAP_HOST:9092"
gcloud config set project "$PROJECT"
```

Enable the APIs used by the project:

```bash
gcloud services enable \
  managedkafka.googleapis.com run.googleapis.com \
  dataproc.googleapis.com bigquery.googleapis.com \
  bigquerystorage.googleapis.com storage.googleapis.com \
  composer.googleapis.com compute.googleapis.com \
  artifactregistry.googleapis.com cloudbuild.googleapis.com \
  logging.googleapis.com monitoring.googleapis.com
```

Create the bucket only if it does not already exist:

```bash
gcloud storage buckets create "gs://$BUCKET" \
  --location="$REGION" --uniform-bucket-level-access
```

Provision service accounts and grant IAM permissions from the [IAM matrix](#identity-and-access) before deploying runtime services. Existing resources can be reused after validation. These commands can incur charges.

### 2. Managed Kafka

Provision the cluster in the selected region using the Managed Kafka console, attach the approved subnet and confirm that the cluster is ready. Inspect the cluster and topics:

```bash
gcloud managed-kafka clusters describe "$CLUSTER" --location="$REGION"
gcloud managed-kafka topics list --cluster="$CLUSTER" --location="$REGION"
```

If the topic does not exist, a four-partition reference configuration is:

```bash
gcloud managed-kafka topics create "$TOPIC" \
  --cluster="$CLUSTER" --location="$REGION" \
  --partitions=4 --replication-factor=3
```

Size partitions, capacity and retention from measured workload and recovery needs, rather than treating this example as a sizing recommendation.

### 3. BigQuery datasets and tables

From the repository root, after reviewing the SQL and configured dataset names:

```bash
bq --location="$REGION" mk --dataset "$PROJECT:$DATASET"
bq --location="$REGION" query --use_legacy_sql=false < sql/schema.sql
bq --location="$REGION" query --use_legacy_sql=false < sql/reporting_views.sql
```

Skip dataset creation if it already exists. Use the same location for the dataset and query jobs. The scripts target `retailstream_360`; edit them if you choose a different dataset. In production, provision tables and views via controlled migrations.

### 4. Cloud Run producer

```bash
(cd producer && gcloud run deploy "$RUN_SERVICE" \
  --source=. --function=publish_orders --base-image=python311 \
  --region="$REGION" --service-account="$RUN_SA" \
  --network=default --subnet=default \
  --vpc-egress=private-ranges-only \
  --set-env-vars="BOOTSTRAP=$BOOTSTRAP,TOPIC=$TOPIC" \
  --no-allow-unauthenticated)
```

Replace the example `default` network/subnet with your approved network. Validate private DNS resolution, egress and reachability to the Kafka listener. Grant invocation only to approved callers.

**Publish ten test events:**

```bash
RUN_URL=$(gcloud run services describe "$RUN_SERVICE" \
  --region="$REGION" --format='value(status.url)')
curl -fsS -X POST "$RUN_URL" \
  -H "Authorization: Bearer $(gcloud auth print-identity-token)" \
  -H 'Content-Type: application/json' \
  -d '{"count":10}'
```

Expected successful response for the reference producer (illustrative, not measured):

```json
{"requested": 10, "published": 10, "failed_or_unconfirmed": 0}
```

The demo API accepts integer `count` values from 1 to 100. Reconcile partial publishes before retrying: each new invocation can generate new synthetic event IDs.

### 5. Resolve and upload Spark JARs

The baseline Maven coordinates in `dependencies/pom.xml` are:

| Dependency | Version | Purpose |
| :--- | :--- | :--- |
| `org.apache.spark:spark-sql-kafka-0-10_2.13` | `3.5.3` | Spark Kafka source connector |
| `com.google.cloud.hosted.kafka:managed-kafka-auth-login-handler` | `1.0.5` | Google Cloud Kafka authentication handler |
| Transitive libraries | Maven-resolved | Kafka clients, token support and other required dependencies |
| Spark BigQuery connector | Runtime-provided baseline | BigQuery writes; confirm availability in the selected runtime |

Resolve the complete dependency tree instead of downloading individual JARs by hand:

```bash
cd dependencies
mvn -B dependency:tree -DoutputFile=dependency-tree.txt
mvn -B dependency:copy-dependencies -DincludeScope=runtime \
  -DoutputDirectory=target/jars
(cd target/jars && sha256sum *.jar) > jars.sha256
ls -1 target/jars
```

Review the resolved versions, licenses, security findings and duplicate libraries already supplied by Spark or the runtime. Remove incompatible overlaps and regenerate the checksum manifest for the approved JAR set before uploading. Confirm the Spark/Scala binary compatibility and test the authentication handler in your selected runtime.

```bash
PREFIX="artifacts/kafka-spark-3.5.3-scala2.13/v1"
gcloud storage cp target/jars/*.jar "gs://$BUCKET/$PREFIX/"
gcloud storage cp pom.xml dependency-tree.txt jars.sha256 \
  "gs://$BUCKET/$PREFIX/"
cd ..
```

The original POC referenced 46 JARs under `jars-complete/`. Its exact inventory was not recovered. The versioned recipe above is a reference approach, not a claim to reproduce that exact artifact set. Avoid mixing dependency releases in a single prefix.

### 6. Submit a Spark processing window

Review `spark/kafka_orders_to_bq.py` first; configure its Kafka bootstrap and topic for your deployment. Confirm that the runtime provides the BigQuery Python client as well as the compatible Spark BigQuery connector; package missing dependencies if required.

```bash
gcloud storage cp spark/kafka_orders_to_bq.py \
  "gs://$BUCKET/scripts/kafka_orders_to_bq.py"

JARS=$(gcloud storage ls "gs://$BUCKET/$PREFIX/*.jar" | paste -sd, -)

gcloud dataproc batches submit pyspark \
  "gs://$BUCKET/scripts/kafka_orders_to_bq.py" \
  --region="$REGION" --version=2.3 --subnet=default \
  --service-account="$SPARK_SA" --ttl=1800s \
  --labels=app=kafka-orders-stream --jars="$JARS" \
  --properties=spark.driver.cores=4,spark.driver.memory=4g,spark.executor.cores=4,spark.executor.memory=4g,spark.executor.instances=2,spark.dynamicAllocation.enabled=false \
  -- --project="$PROJECT" --dataset="$DATASET" \
  --table=orders --staging-table=orders_stg --reject-table=orders_rejects \
  --bq-location="$REGION" \
  --checkpoint="gs://$BUCKET/checkpoints/kafka_orders_to_bq/" \
  --run-seconds=300 --poll-seconds=30 --max-offsets=10000
```

| Execution control | Baseline |
| :--- | ---: |
| Streaming window | 300 seconds |
| Trigger interval | 30 seconds |
| Maximum offsets per trigger | 10,000 |
| Batch safety TTL | 1,800 seconds |
| Executors | 2 |
| Cores / memory per executor | 4 / 4 GiB |

Startup, shutdown and long-running writes can extend the effective window. Never run concurrent writers against the same streaming checkpoint. A new checkpoint may re-read retained Kafka events; the MERGE key protects against repeated Kafka coordinates within the same cluster/topic identity, but does not deduplicate semantically identical events at different offsets.

### 7. Cloud Composer orchestration

```mermaid
flowchart TD
    A[Every 10 minutes] --> B{Active Spark batch?}
    B -->|Yes| C[Skip submission]
    B -->|No| D[Optional demo event publish]
    D --> E[Discover approved JARs in GCS]
    E --> F[Build Dataproc batch request]
    F --> G[Submit bounded Spark job]
    G --> H{Batch result}
    H -->|Success| I[Complete]
    H -->|Failure| J[Investigate and alert]
    classDef blue fill:#E8F0FE,stroke:#4285F4,color:#17365D;
    classDef green fill:#E6F4EA,stroke:#188038,color:#174B27;
    classDef red fill:#FCE8E6,stroke:#D93025,color:#8B1A15;
    class A,B,D,E,F,G,H blue;
    class C,I green;
    class J red;
```

Review the DAG source, replace hard-coded environment values, confirm the Airflow Google provider and deferrable operator support, and add an alerting integration before production. The alert branch above represents the intended operational response, not an implemented notification task.

In Composer's Airflow UI, configure the variables:

| Variable | Example |
| :--- | :--- |
| `retailstream_batch_service_account` | Dedicated Spark runtime SA email |
| `retailstream_generate_demo_events` | `false` by default; `true` for synthetic testing |

Import the DAG into the environment:

```bash
gcloud composer environments storage dags import \
  --environment="$COMPOSER_ENV" --location="$REGION" \
  --source=airflow/kafka_orders_streaming_dag.py
```

Open the Airflow UI, check for import errors, unpause `kafka_to_bq_streaming_orchestrator`, then trigger one manual run. The reference DAG uses `*/10 * * * *`, `catchup=False` and `max_active_runs=1`. Avoid ambiguous resubmissions; reconcile existing Dataproc batches first.

## Identity and access

Use separate workload service accounts. Treat the following as a starting role matrix; custom roles, resource-level IAM and Kafka ACLs may be needed for your organization's policy. Avoid granting broad Owner/Editor access.

| Principal | IAM roles | Scope |
| :--- | :--- | :--- |
| Cloud Run runtime | `roles/managedkafka.client` | Kafka project |
| Composer runtime | `roles/composer.worker`, `roles/dataproc.editor` | Approved project (tighten for production) |
| Composer runtime | `roles/run.invoker` | Specific Cloud Run service |
| Composer runtime | `roles/iam.serviceAccountUser` | Spark workload service account |
| Composer runtime | `roles/storage.objectViewer` | Artifact bucket |
| Spark workload | `roles/dataproc.worker`, `roles/managedkafka.client`, `roles/bigquery.jobUser` | Relevant projects |
| Spark workload | `roles/bigquery.dataEditor` | Target/staging dataset |
| Spark workload | `roles/storage.objectViewer` / `roles/storage.objectAdmin` | Artifact bucket / checkpoint bucket, respectively |
| Tableau query identity | `roles/bigquery.jobUser`, `roles/bigquery.dataViewer` | Billing project / reporting dataset or authorized views |
| Tableau query identity | `roles/bigquery.readSessionUser` | If BigQuery Storage Read API is used |

**Example bindings** (run only after reviewing scope and creating the relevant identities):

```bash
gcloud projects add-iam-policy-binding "$PROJECT" \
  --member="serviceAccount:$RUN_SA" --role=roles/managedkafka.client

gcloud run services add-iam-policy-binding "$RUN_SERVICE" \
  --region="$REGION" --member="serviceAccount:$COMPOSER_SA" \
  --role=roles/run.invoker

gcloud iam service-accounts add-iam-policy-binding "$SPARK_SA" \
  --member="serviceAccount:$COMPOSER_SA" \
  --role=roles/iam.serviceAccountUser
```

Complete the remaining grants in the matrix using the GCP console or approved IaC. Preserve Google-managed service-agent roles; provisioning, deployment, Cloud Build, Shared VPC and Composer-generation-specific grants are separate from workload permissions. See the implementation guide for more detail. Production should separate writable checkpoint storage from read-only artifacts.

## Data model

### BigQuery objects

| Object | Grain / purpose |
| :--- | :--- |
| `orders` | Accepted Kafka event records |
| `orders_stg_*` | Temporary per-batch staging tables used by reference MERGE |
| `orders_rejects` | Invalid or malformed events and reason codes |
| `v_orders_current` | Latest accepted record per order and product; reference business view |
| `v_pipeline_events` | Accepted and rejected event metadata for monitoring |

The original POC also referenced `orders_stg`. The reference consumer creates unique staging table names and removes them after the write attempt. Establish cleanup rules for abandoned staging tables.

<details>
<summary><strong>Full 27-field BigQuery data contract</strong></summary>

All fields are nullable in the supplied schema; application validation enforces selected required attributes.

| Field | Type | Meaning |
| :--- | :--- | :--- |
| `event_id` | STRING | Logical event identifier |
| `event_type` | STRING | Event action/type |
| `schema_version` | INTEGER | Contract version |
| `order_id` | STRING | Business order identifier |
| `customer_id` | STRING | Customer identifier |
| `product_id` | STRING | Product identifier |
| `product_name` | STRING | Product display name |
| `category` | STRING | Product category |
| `quantity` | INTEGER | Ordered quantity |
| `unit_price` | INTEGER | Unit price in agreed monetary unit |
| `total_amount` | INTEGER | Extended order-line amount |
| `currency` | STRING | Currency code |
| `city` | STRING | City |
| `payment_method` | STRING | Payment channel |
| `order_status` | STRING | Order lifecycle state |
| `event_timestamp` | TIMESTAMP | Source event time |
| `order_date` | DATE | Derived event date (UTC baseline) |
| `sales_value` | NUMERIC | Analytical sales amount |
| `topic` | STRING | Kafka topic |
| `partition` | INTEGER | Kafka partition |
| `offset` | INTEGER | Kafka offset |
| `kafka_key` | STRING | Kafka message key |
| `kafka_timestamp` | TIMESTAMP | Kafka record timestamp |
| `raw_payload` | STRING | Original message payload |
| `error_reason` | STRING | Validation failure reason |
| `processed_at` | TIMESTAMP | Processing timestamp |
| `spark_batch_id` | INTEGER | Streaming micro-batch ID |

</details>

**Business semantics:** the current-order view assumes `(order_id, product_id)` uniquely identifies an order line. If repeated products on separate lines are allowed, introduce an explicit line ID. Confirm event ordering/versioning, accepted revenue statuses, currency handling, monetary units, and business timezone before publishing financial KPIs. Restrict raw payload access and apply retention policies.

## Analytics and dashboards

Create a Tableau Cloud workbook using a direct BigQuery connection to the reporting views. For the existing Google Sheets POC, connect via Google Drive and establish a separate BigQuery-to-Sheets synchronization process if required. Do not use Google Sheets as an obligatory production warehouse hop.

### Dashboard 01 — E-commerce Sales Intelligence

| KPI / Visualization | Field or calculation |
| :--- | :--- |
| Revenue | `SUM([sales_value])` within approved revenue statuses and one currency |
| Total orders | `COUNTD([order_id])` |
| Unique customers | `COUNTD([customer_id])` |
| Products sold | `SUM([quantity])` within approved statuses |
| Average order value | Revenue divided by distinct eligible orders |
| Cancellation rate | Distinct cancelled orders / distinct orders; use consistent order-level status |
| Revenue trend | `order_date` vs. revenue |
| Top 10 products | `product_name` vs. revenue |
| Category and city analytics | Revenue bars / heatmap |
| Payment and status distribution | Distinct orders by payment method or status |

### Dashboard 02 — Streaming Pipeline Observability

| Metric | Definition |
| :--- | :--- |
| Processed events | Count of unique topic/partition/offset identities |
| Rejected events | Unique message identities with non-empty error reason |
| Success rate | Accepted messages / total processed messages |
| Processing latency | `DATEDIFF('second', [kafka_timestamp], [processed_at])` |
| End-to-end latency | `DATEDIFF('second', [event_timestamp], [processed_at])` |
| P95 latency | 95th percentile of per-event latency (connector support permitting) |
| Latest processing time | `MAX([processed_at])` |
| Partition distribution | Event counts by topic and partition |
| Error breakdown | Rejected event counts by error reason |

Use separate data sources or appropriately scoped filters for the two dashboards. Add a freshness indicator. Spark batch IDs are checkpoint/query scoped; offsets alone do not measure consumer lag. True backlog monitoring needs broker end offsets and consumed/committed positions.

**Visual theme:** navy `#10243B`, teal `#0D9488`, blue `#2563EB`, amber `#F59E0B`, red `#EF4444`, light background `#F1F5F9`. Use six KPI cards, a wide trend chart and a compact grid of supporting visualizations. No dashboard screenshot is included because actual Tableau output was not supplied.

## Operations

### Smoke tests and acceptance checks

```bash
# Run against the project after creating reporting views.
bq --location="$REGION" query --use_legacy_sql=false < sql/checks.sql

gcloud dataproc batches list --region="$REGION" \
  --filter='labels.app=kafka-orders-stream'
```

| Test | Expected result |
| :--- | :--- |
| Publish a controlled set of events | Producer acknowledges requested messages |
| Consume valid payloads | Accepted events appear in `orders` |
| Inject an invalid payload in a test topic/environment | Invalid event appears in `orders_rejects` |
| Restart with same checkpoint | No duplicate Kafka identities in the target |
| Interrupt a batch | Recovery succeeds; reconcile counts and incomplete writes |
| Trigger overlapping DAG runs | No concurrent checkpoint writers |
| Compare Tableau with SQL | KPIs agree for identical filters and reporting definitions |
| Check IAM with a denied identity | Unauthorized access is blocked |

These are acceptance criteria, not results of live tests.

### Troubleshooting

| Symptom | Investigate first |
| :--- | :--- |
| Producer message timeout | VPC egress, private DNS, bootstrap endpoint, Kafka reachability |
| SASL authentication error | Workload identity, Kafka client IAM, token provider and callback handler |
| `ClassNotFoundException` | Kafka/auth JARs, Spark and Scala binary compatibility |
| `NoSuchMethodError` / linkage errors | Conflicting runtime and uploaded libraries |
| BigQuery access denied | Dataset writer grant, job permission and dataset location |
| Batch never terminates | Query termination behavior, outstanding writes, TTL and backlog |
| Duplicate rows | MERGE key, competing consumers, checkpoint changes and logical event deduplication |
| Dashboard stale | Batch delay, extract schedule, synchronization job or caching |

### Recovery playbook

1. Pause the Composer schedule and identify the active Dataproc batch.
2. Capture logs, checkpoint path, dependency manifest and recent Kafka offsets.
3. Fix the underlying issue; do not delete checkpoint state as a routine fix.
4. Resume with the same compatible checkpoint and approved artifacts where possible.
5. Reconcile accepted/rejected counts and duplicate keys before unpausing reporting.
6. For intentional replay, use an isolated checkpoint and controlled destination, then reconcile and merge.

### Production readiness roadmap

| Area | Required before production |
| :--- | :--- |
| Security | Dedicated SAs, least privilege, private networking, secrets and credential policy |
| Reliability | Restart/replay tests, idempotency across sinks, deployment rollback and recovery drills |
| Observability | Actual consumer lag, freshness, error-rate and job-failure alerts; incident ownership |
| Data governance | PII classification, restricted raw payloads, retention, lineage and access auditing |
| Performance | Load tests, partition sizing, Spark tuning, measured p95 freshness and SLA |
| Cost | Budget alerts, quotas, BigQuery partitioning/clustering, storage lifecycle and Composer sizing |
| Delivery | Versioned artifacts, CI/CD, environment-specific configuration and infrastructure as code |

The reference source is a foundation for this roadmap. It has not been deployed or integration-tested by the documentation author against live GCP infrastructure. Exactly-once end-to-end delivery is not guaranteed by checkpointing alone.

## Documentation

| Resource | Description |
| :--- | :--- |
| [Enterprise Implementation Guide (PDF)](docs/RetailStream_360_Enterprise_Implementation_Guide.pdf) | 28-page internal architecture, implementation, IAM, dependency, analytics and operations guide |
| [Architecture diagram](docs/architecture.png) | High-resolution organizational target architecture |
| [Maven configuration](dependencies/pom.xml) | Baseline Kafka connector and authentication dependencies |
| [Airflow DAG](airflow/kafka_orders_streaming_dag.py) | Bounded batch orchestration reference |
| [SQL validation](sql/checks.sql) | Duplicate identity and event processing checks |

### Official references

[Google Cloud Managed Kafka](https://cloud.google.com/managed-service-for-apache-kafka/docs) · [Cloud Run](https://cloud.google.com/run/docs) · [Dataproc Serverless](https://cloud.google.com/dataproc-serverless/docs) · [Cloud Composer](https://cloud.google.com/composer/docs) · [BigQuery](https://cloud.google.com/bigquery/docs) · [Spark Structured Streaming](https://spark.apache.org/docs/3.5.3/structured-streaming-programming-guide.html) · [Tableau Cloud Help](https://help.tableau.com/current/online/en-us/)

## Project ownership and usage

**Project:** RetailStream 360  
**Domain:** Retail / E-commerce Analytics  
**Discipline:** Cloud Data Engineering, Streaming and Business Intelligence  
**Documentation version:** 1.0 · December 2026

Review third-party license obligations before distribution. No repository license is asserted by this README; choose an appropriate license if you intend to release the source publicly. Sanitize internal project configuration and documentation before publication.

---

<div align="center">

**RetailStream 360**

*Ingest · Process · Transform · Analyze · Deliver*

Designed around managed cloud services, reliable data movement and trusted business insights.

</div>
