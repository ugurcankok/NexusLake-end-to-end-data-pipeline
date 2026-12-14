"""Kafka -> S3 landing: file content, file split and commit-after-upload ordering."""
import io

import pytest

pq = pytest.importorskip("pyarrow.parquet")

from src.ingestion.landing import LANDING_SCHEMA, land_messages, object_key  # noqa: E402
from fakes import FakeConsumer, FakeMessage  # noqa: E402
from datetime import datetime, timezone  # noqa: E402


def _run(messages, **kw):
    events, uploads = [], []

    def upload(key, body):
        events.append("upload")
        uploads.append((key, pq.read_table(io.BytesIO(body))))

    stats = land_messages(FakeConsumer(messages, events), upload, **kw)
    return stats, events, uploads


def test_lands_all_messages_with_kafka_schema():
    stats, events, uploads = _run([FakeMessage(0, b"a"), FakeMessage(1, b"b")])
    assert stats == {"files": 1, "rows": 2}
    table = uploads[0][1]
    assert table.schema.equals(LANDING_SCHEMA)
    assert table.column("value").to_pylist() == [b"a", b"b"]
    assert table.column("offset").to_pylist() == [0, 1]


def test_commit_only_after_upload_and_split_into_files():
    stats, events, uploads = _run([FakeMessage(i) for i in range(5)], max_rows_per_file=2)
    assert stats == {"files": 3, "rows": 5}
    assert events == ["upload", "commit"] * 3


def test_failed_upload_does_not_commit():
    events = []

    def upload(key, body):
        raise IOError("s3 down")

    with pytest.raises(IOError):
        land_messages(FakeConsumer([FakeMessage(0)], events), upload)
    assert "commit" not in events


def test_empty_topic_writes_nothing():
    stats, events, uploads = _run([])
    assert stats == {"files": 0, "rows": 0} and events == []


def test_kafka_error_raises():
    with pytest.raises(RuntimeError):
        _run([FakeMessage(0, error="broker down")])


def test_object_key_is_date_partitioned():
    key = object_key(datetime(2026, 12, 14, 20, 0, tzinfo=timezone.utc))
    assert key.startswith("landing/transactions/ingest_date=2026-12-14/part-20261214T200000-")
    assert key.endswith(".parquet")
