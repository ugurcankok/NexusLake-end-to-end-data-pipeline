# ADR 0002: Where duplicates are removed (producer + Silver MERGE)

* Status: accepted
* Date: 2026-12-14

## Context
Delivery is at-least-once in several places: the producer can retry, Kafka can redeliver, a Spark
micro-batch can be replayed after a failure. Before this change Silver used a plain `append`, so a replayed
or re-sent `transaction_id` appeared twice in Silver and inflated Gold totals.

## Options
1. Producer only (Redis `SET NX`): cheap, but covers only a 1-hour TTL window and only the producer side.
2. Silver only: correct, but duplicates still travel through Kafka and Bronze.
3. Gold `SELECT DISTINCT`: hides the problem; Silver stays wrong for every other consumer.
4. **Both 1 and 2.**

## Decision
Option 4. The producer keeps Redis for early rejection. Silver writes with `foreachBatch`:
`dropDuplicates(["transaction_id"])` inside the batch, then an insert-only Delta
`MERGE ... ON t.transaction_id = s.transaction_id WHEN NOT MATCHED THEN INSERT *`
(`src/processing/silver_dedup.py`). Re-running the same batch is a no-op, so Silver is effectively-once.

The Silver checkpoint moved from `silver_v1` to `silver_v2` because the sink type changed. The new
checkpoint re-reads all of Bronze once; MERGE skips ids already in Silver, which also proves idempotency.

## Consequences
* Insert-only MERGE does not update or delete rows, so no deletion vectors are written.
* Duplicates written *before* this change stay in Silver; remove them once by hand if needed.
* MERGE has to look up the target. It is fast at this size; at 100× volume the join gets expensive
  → partition Silver by date and add the date to the merge condition (estimate, not measured).
* Bronze still contains duplicates on purpose: it is the raw record of what arrived.

## Would change if
* Late duplicates older than a known window never happen → restrict the merge to recent partitions.
* Records with the same id can legitimately change → `WHEN MATCHED THEN UPDATE` (needs deletion-vector settings checked for readers).
