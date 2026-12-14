"""Kafka -> S3 landing zone.

Databricks Free Edition serverless cannot reach the local Kafka broker (outbound access is limited to an
allow-list, ngrok is not on it). Instead of Databricks pulling from Kafka, this Airflow task pushes the raw
messages to S3 as Parquet files; Bronze reads them from there (see docs/decisions/0003-s3-landing-zone.md).

Delivery: offsets are committed only after the file is uploaded. A crash between upload and commit
re-lands the same messages (at-least-once); Silver removes the duplicates with MERGE.
"""
import io
import logging
import os
import uuid
from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger("NexusLanding")

TOPIC = "nexus_transactions"
LANDING_PREFIX = "landing/transactions"

# Same columns and types as Spark's Kafka source, so the Bronze table schema does not change.
LANDING_SCHEMA = pa.schema([
    ("key", pa.binary()),
    ("value", pa.binary()),
    ("topic", pa.string()),
    ("partition", pa.int32()),
    ("offset", pa.int64()),
    ("timestamp", pa.timestamp("ms", tz="UTC")),
    ("timestampType", pa.int32()),
])

CONSUMER_CONF = {
    "bootstrap.servers": "broker:29092",
    "group.id": "nexuslake_landing",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,   # commit by hand, after the upload
}


def message_to_row(msg) -> dict:
    ts_type, ts_ms = msg.timestamp()
    return {
        "key": msg.key(),
        "value": msg.value(),
        "topic": msg.topic(),
        "partition": msg.partition(),
        "offset": msg.offset(),
        "timestamp": datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc),
        "timestampType": ts_type,
    }


def to_parquet_bytes(rows: list) -> bytes:
    buf = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(rows, schema=LANDING_SCHEMA), buf)
    return buf.getvalue()


def object_key(now: datetime) -> str:
    """Date-partitioned, unique file name, e.g. landing/transactions/ingest_date=2026-12-14/part-...parquet"""
    return f"{LANDING_PREFIX}/ingest_date={now:%Y-%m-%d}/part-{now:%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}.parquet"


def land_messages(consumer, upload, max_rows_per_file=10_000, idle_timeout=5.0, now=None) -> dict:
    """Polls until the topic is idle; uploads a file every max_rows_per_file rows, then commits."""
    now = now or (lambda: datetime.now(timezone.utc))
    rows, files, total = [], 0, 0

    def flush():
        nonlocal rows, files, total
        if not rows:
            return
        upload(object_key(now()), to_parquet_bytes(rows))
        consumer.commit(asynchronous=False)   # only after a successful upload
        files += 1
        total += len(rows)
        rows = []

    while True:
        msg = consumer.poll(idle_timeout)
        if msg is None:          # nothing new for idle_timeout seconds
            break
        if msg.error():
            raise RuntimeError(f"Kafka error: {msg.error()}")
        rows.append(message_to_row(msg))
        if len(rows) >= max_rows_per_file:
            flush()
    flush()
    return {"files": files, "rows": total}


def run_landing():
    import boto3
    from confluent_kafka import Consumer

    bucket = os.environ["AWS_BUCKET_NAME"]
    s3 = boto3.client(
        "s3",
        aws_access_key_id=os.environ["AWS_ACCESS_KEY"],
        aws_secret_access_key=os.environ["AWS_SECRET_KEY"],
        region_name=os.getenv("AWS_REGION") or None,
    )

    consumer = Consumer(CONSUMER_CONF)
    consumer.subscribe([TOPIC])
    try:
        stats = land_messages(consumer, lambda key, body: s3.put_object(Bucket=bucket, Key=key, Body=body))
    finally:
        consumer.close()
    logger.info(f"Landing complete: {stats['rows']} message(s) in {stats['files']} file(s) -> s3://{bucket}/{LANDING_PREFIX}/")
    return stats
