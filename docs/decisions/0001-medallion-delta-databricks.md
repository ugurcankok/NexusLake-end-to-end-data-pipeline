# ADR 0001: Medallion layers, Delta Lake and Databricks Free Edition

* Status: accepted
* Date: 2026-12-14

## Context
Mock transactions arrive continuously from Kafka. We need raw history (for replay), a cleaned table and
business aggregates that Athena can query, on a personal budget.

## Options
* **Layout:** single table vs. medallion (Bronze raw / Silver clean / Gold aggregates).
* **Table format:** plain Parquet, Delta Lake, Apache Iceberg.
* **Compute:** local Spark in Docker, Databricks Free Edition (serverless), AWS EMR/Glue jobs.

## Decision
* **Medallion.** Bronze keeps the raw Kafka bytes, so Silver can be rebuilt after a bug or a rule change.
  Quality rules and quarantine live at one place (Silver), Gold only aggregates.
* **Delta Lake.** ACID writes on S3, `MERGE` (used for Silver deduplication, ADR 0002), time travel, and
  a transaction log that streaming checkpoints and the Glue crawler (native Delta tables) understand.
  Iceberg would also work; Delta is the native format on Databricks.
* **Databricks Free Edition.** Managed Spark at no cost, run through the Jobs API from Airflow.

## Consequences
* Serverless only: no cluster, Spark configs mostly fixed; Kafka must be reachable from the internet (ngrok).
* Gold is written with Athena-compatible Delta settings (reader v1 / writer v2, no deletion vectors).
* Two extra copies of the data (Bronze, Silver) cost S3 space; negligible at this volume.

## Would change if
* Volume grows to where serverless limits or ngrok become the bottleneck → paid workspace or EMR, Kafka in the cloud.
* A consumer needs Iceberg (e.g. a non-Delta engine) → re-evaluate the format (optional Iceberg experiment in the roadmap).
