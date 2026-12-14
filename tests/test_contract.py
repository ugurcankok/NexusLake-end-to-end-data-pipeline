"""Data contract: example records against the Avro schema (fastavro) and the business rules."""
import json
from pathlib import Path

import pytest

fastavro = pytest.importorskip("fastavro")
from fastavro.validation import validate  # noqa: E402

from quality.rules import validate_record  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
CONTRACT = ROOT / "contracts"
NOW_MS = 1_765_000_000_000  # fixed "now" so the examples never expire


def _schema():
    return fastavro.parse_schema(json.loads((CONTRACT / "transaction.v1.avsc").read_text()))


def _examples(name):
    return json.loads((CONTRACT / "examples" / name).read_text())


def _passes(record, schema):
    record = {k: v for k, v in record.items() if not k.startswith("_")}
    schema_ok = validate(record, schema, raise_errors=False)
    return schema_ok and not validate_record(record, now_ms=NOW_MS)


def test_runtime_schema_matches_contract():
    runtime = json.loads((ROOT / "src/schemas/transaction_schema.avsc").read_text())
    contract = json.loads((CONTRACT / "transaction.v1.avsc").read_text())
    assert runtime == contract


@pytest.mark.parametrize("record", _examples("valid.json"))
def test_valid_examples_pass(record):
    assert _passes(record, _schema())


@pytest.mark.parametrize("record", _examples("invalid.json"), ids=lambda r: r["_why"])
def test_invalid_examples_fail(record):
    assert not _passes(record, _schema())
