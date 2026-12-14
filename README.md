# NexusLake: Medallion Data Lake with Kafka, Airflow, Databricks and Athena

[![CI](https://github.com/ugurcankok/NexusLake-end-to-end-data-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/ugurcankok/NexusLake-end-to-end-data-pipeline/actions/workflows/ci.yml)

![Architecture](architecture_diagram.jpg)

## Overview

NexusLake is an end-to-end data pipeline that follows the Medallion (Bronze / Silver / Gold) pattern.
Mock transactions are produced to Kafka (Avro + Schema Registry) by an Airflow DAG, transformed by
PySpark jobs running on **Databricks serverless compute**, stored as **Delta tables on AWS S3**, and
queried with **AWS Athena** through the Glue Data Catalog.

The setup is hybrid: Kafka, Redis, Postgres and Airflow run locally in Docker, while Spark runs in the cloud.
Databricks never connects to the local machine: an Airflow task pushes the Kafka messages to an **S3 landing
zone** and Bronze reads them from there (Databricks Free Edition serverless only reaches an allow-list of domains).

## How it works

1. **Ingestion (Airflow DAG `nexuslake_ingestion_v1`, every 5 minutes):** a Python producer generates 10 mock
   transactions, checks each `transaction_id` in Redis, serializes the message with the Avro schema
   (`src/schemas/transaction_schema.avsc`, registered in Schema Registry) and writes it to the Kafka topic `nexus_transactions`.
2. **Transformation (Airflow DAG `nexuslake_transformation_v1`, daily at 17:00):** four tasks run in order.
   * **Landing (in Airflow):** `src/ingestion/landing.py` consumes new Kafka messages and writes them unchanged
     (key, Avro bytes, partition, offset, timestamp) as Parquet to `s3://<bucket>/landing/transactions/ingest_date=YYYY-MM-DD/`.
     Kafka offsets are committed only after the upload succeeds.

   The next three run on Databricks; Airflow submits each one with the Jobs API (`DatabricksSubmitRunOperator`).
   * **Bronze:** picks up new landing files (file stream source, `availableNow` trigger) and appends the raw records to a Delta table.
   * **Silver:** reads Bronze, parses the Avro payload and casts types, then writes a Delta table with an
     insert-only `MERGE` on `transaction_id`, so a replayed or duplicated record is stored once.
   * **Gold:** aggregates Silver into `customer_spending_summary` and `currency_stats` (overwrite, Athena-compatible Delta settings).
3. **BI:** a Glue Crawler (Delta Lake data source, native tables) registers the Gold tables in the Glue Data Catalog and Athena queries them with SQL.

### Reliability notes
* Kafka producer runs with `enable.idempotence=true` and `acks=all`.
* Redis keeps an atomic reservation (`SET NX`) per `transaction_id`: confirmed after Kafka acknowledges delivery,
  released on failure so the record can be retried. Reservations expire after 1 hour.
* Spark uses checkpoints in S3; the Bronze checkpoint tracks landing files, not Kafka offsets, so deleting the
  Kafka volume does not break Bronze. Kafka offsets are tracked by the consumer group `nexuslake_landing`.

## Project structure

```
dags/                    Airflow DAGs (ingestion, transformation)
src/ingestion/           Mock data generator, Kafka producer, Kafka -> S3 landing
src/processing/          Bronze, Silver, Gold PySpark jobs (run on Databricks)
src/schemas/             Avro schema
src/utils/helpers.py     Paths and secrets (Databricks secrets or environment variables)
contracts/               Data contract: Avro schema, field meanings and example records
docs/decisions/          Architecture decision records (ADR)
infrastructure/          Dockerfile, docker-compose.yml, .env.example
```

## Technologies

Apache Kafka, Confluent Schema Registry (Avro), Redis, Apache Airflow 2.10, PostgreSQL, Docker Compose,
Databricks (serverless), PySpark, Delta Lake, AWS S3, AWS Glue (Crawler, Data Catalog), AWS Athena.

## Getting started

### Prerequisites
* Docker and Docker Compose
* AWS account (S3 bucket, Glue, Athena) and an IAM access key
* Databricks workspace (the Free Edition works) and a personal access token

### 1. Configure secrets (never commit them)
Create a Databricks secret scope and store the credentials there. The jobs read them at runtime.

```bash
export DBX_HOST=<your-workspace-host>          # e.g. dbc-xxxx.cloud.databricks.com
printf "Databricks token: "; read -s DBX_TOKEN; echo; export DBX_TOKEN

curl -s -X POST "https://$DBX_HOST/api/2.0/secrets/scopes/create" \
  -H "Authorization: Bearer $DBX_TOKEN" \
  -d '{"scope":"nexuslake","initial_manage_principal":"users"}'

put() { printf "$1: "; read -s v; echo; curl -s -X POST "https://$DBX_HOST/api/2.0/secrets/put" \
  -H "Authorization: Bearer $DBX_TOKEN" \
  -d "{\"scope\":\"nexuslake\",\"key\":\"$1\",\"string_value\":\"$v\"}"; }

put aws_access_key
put aws_secret_key
put aws_bucket_name              # only if your bucket is not called 'nexuslake'
```

### 2. Upload the project to Databricks
Put the `src/` folder in your workspace (a Git folder or `/Workspace/Users/<you>/NexusLake`).
The jobs expect `src/processing`, `src/utils` and `src/schemas` next to each other.

### 3. Start the local stack
```bash
cd infrastructure
cp .env.example .env        # fill in the values
docker compose up -d --build
```
`.env` values: `AIRFLOW_CONN_DATABRICKS_DEFAULT` (token with the `all-apis` scope), `NEXUS_DATABRICKS_REPO_PATH`
(path of the Git folder, e.g. `/Workspace/Users/<you>/<repo>`), and `AWS_ACCESS_KEY`, `AWS_SECRET_KEY`,
`AWS_BUCKET_NAME`, `AWS_REGION` for the landing task.

### 4. Run the pipeline
Open Airflow at http://localhost:8080 (default login `admin` / `pass`, change it through `AIRFLOW_ADMIN_PASSWORD`).
Enable and trigger `nexuslake_ingestion_v1`, then `nexuslake_transformation_v1`.
Spark logs for each step are visible on the Databricks run page.

### 5. Query with Athena
Create a Glue database, then a Glue Crawler with two **Delta Lake** data sources
(`s3://<bucket>/gold/customer_spending_summary/` and `s3://<bucket>/gold/currency_stats/`) and
**Create native tables** enabled. The crawler role needs read access to the bucket. Then in Athena:

```sql
SELECT * FROM nexuslake.customer_spending_summary LIMIT 10;
SELECT * FROM nexuslake.currency_stats;
```

## Data quality and tests

Quality rules live in `src/quality/rules.py` (pure Python) and are enforced at three points:

| Where | Check | On failure |
|-------|-------|------------|
| Contract | `contracts/transaction.v1.*`: schema + rules + valid/invalid examples | CI fails |
| Producer | `validate_record`: non-empty id, positive customer id, amount range, supported currency, sane timestamp | record is skipped and logged |
| Silver | same rules as a Spark condition (`src/quality/spark_checks.py`) | row goes to `quarantine/transactions` on S3 instead of Silver |
| Silver | insert-only `MERGE` on `transaction_id` (`src/processing/silver_dedup.py`) | duplicate is not written |
| Gold | reconciliation: row counts and total amounts of both Gold tables must equal Silver | job fails **before** writing, Athena never sees bad data |

Run the unit tests locally:

```bash
pip3 install -r requirements-dev.txt
pytest
```

Spark and Delta tests need Java 17; the DAG tests need `apache-airflow` and are skipped without it.
GitHub Actions runs the same suite on every push to `main` and every pull request (`.github/workflows/ci.yml`).

## Baseline metrics (NL-0)

Measured on 2026-12-14 on a fresh Databricks Free Edition workspace, to compare later phases against.
**Small-data run:** only 23 messages (15 unique transactions) went through the pipeline, so the times below
are mostly fixed overhead (serverless start-up, job submission), not processing cost. Re-measure on a full day of data.

| Metric | Value (small data) | How it was measured |
|--------|-------------------|---------------------|
| Messages / unique transactions | 23 / 15 | landing + Bronze rows vs. Silver rows |
| End-to-end DAG time | 197 s (≈3.3 min) | `nexuslake_transformation_v1` run duration in Airflow |
| ├ Landing (Airflow, Kafka → S3) | ≈10 s | task end times in the Airflow log |
| ├ Bronze / Silver / Gold (Databricks) | ≈62 s / ≈63 s / ≈62 s | same; almost all of it is serverless overhead |
| Quarantine rate | 0 % (0 / 15) | quarantine rows / (Silver + quarantine rows) |
| Duplicates removed by Silver | 8 of 23 (35 %) | Bronze rows − Silver rows; the 8 were replayed on purpose to test `MERGE` (Delta history: 15 source rows, 7 inserted) |
| Records per day | not measured yet | needs the ingestion DAG running for a full day (288 runs × up to 10 records) |
| Typical Athena query | not measured yet | Glue crawler not set up on the new workspace yet |

## Decisions

Architecture decision records are in [`docs/decisions/`](docs/decisions/).

## Known limitations / roadmap
* Single Kafka broker, no authentication.
* The landing task is a batch step (runs with the daily DAG), not continuous streaming; files can pile up as small files at higher volume.
* Duplicates written to Silver before the `MERGE` change (checkpoint `silver_v1`) are not removed automatically.
* Infrastructure is created by hand (no Terraform yet).
