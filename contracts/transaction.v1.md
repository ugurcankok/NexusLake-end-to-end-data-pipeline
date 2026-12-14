# Data contract: `transaction` v1

Producer: `src/ingestion/producer.py` → Kafka topic `nexus_transactions` (Avro, Confluent Schema Registry).
Consumers: Bronze → Silver → Gold Spark jobs, Athena.

* Schema: [`transaction.v1.avsc`](transaction.v1.avsc). `src/schemas/transaction_schema.avsc` is the runtime copy and must stay identical (a test checks this).
* Rules: enforced by `src/quality/rules.py` (producer) and `src/quality/spark_checks.py` (Silver). A record that breaks a rule is skipped at the producer and quarantined at Silver.

| Field | Avro type | Meaning | Unit | Valid range |
|-------|-----------|---------|------|-------------|
| `transaction_id` | string | Unique id of the transaction; the deduplication key in Redis and in Silver | – | non-empty, not only whitespace |
| `customer_id` | int | Customer who made the transaction | – | `> 0` |
| `amount` | double | Transaction amount in `currency` | currency unit | `0.01 ≤ amount ≤ 1,000,000` |
| `currency` | string | ISO 4217 code | – | `USD`, `EUR`, `TRY` |
| `timestamp` | long | Event time | epoch milliseconds (UTC) | `≥ 2020-01-01` and `≤ now + 24h` |

## Change policy
* **Compatible (stay on v1):** adding an optional field with a default. Register it in Schema Registry with BACKWARD compatibility.
* **Breaking (new v2 file + new topic or migration plan):** removing or renaming a field, changing a type, tightening a range.
* Every change updates this file, the examples and the tests in the same PR.

## Examples
`examples/valid.json` must pass both the schema and the rules. Each record in `examples/invalid.json` must fail at least one of them; `_why` explains which (it is not part of the record).
