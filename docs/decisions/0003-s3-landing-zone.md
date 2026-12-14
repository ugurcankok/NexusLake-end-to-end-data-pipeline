# ADR 0003: S3 landing zone instead of Databricks reading Kafka through ngrok

* Status: accepted
* Date: 2026-12-14

## Context
Bronze used Spark's Kafka source on Databricks and reached the local broker through an ngrok TCP tunnel.
On a new Databricks Free Edition workspace this fails with `No resolvable bootstrap urls`. A diagnostic job
showed that serverless compute resolves `github.com` and S3, but not `0.tcp.eu.ngrok.io`: outbound access is
limited to an allow-list. The tunnel address also changed on every restart and had to be copied into a secret.

## Options
1. Keep ngrok and ask for the domain to be allowed: not possible on Free Edition.
2. Managed cloud Kafka (e.g. Confluent Cloud): its domain is most likely blocked too, and adds an account.
3. Paid Databricks workspace with open egress: costs money.
4. **Push instead of pull:** a task next to Kafka writes the messages to S3; Databricks reads only S3.

## Decision
Option 4. `land_kafka_to_s3` (Airflow, `src/ingestion/landing.py`) consumes with group `nexuslake_landing`
and writes Parquet files with exactly the Kafka source columns to `landing/transactions/ingest_date=.../`.
Offsets are committed after the upload. Bronze reads the folder with a file stream source; the checkpoint
moved to `bronze_v2` because the source changed. Silver and Gold are unchanged.

## Consequences
* ngrok, the `kafka_bootstrap_servers` secret and the "offset was changed" failure mode are gone.
* At-least-once: a crash between upload and commit lands the same messages again; Silver's MERGE (ADR 0002) removes them.
* Latency follows the DAG schedule (daily). Running the landing task more often makes more, smaller files.
* Airflow now needs S3 credentials (in `.env`, never committed).

## Would change if
* Kafka moves to the cloud with a reachable endpoint → Spark's Kafka source again, or Kafka Connect S3 sink (NL-3 adds Kafka Connect).
* Volume grows → compact landing files or write bigger batches; add lifecycle rules to expire old landing files (NL-5).
