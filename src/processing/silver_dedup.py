"""Silver deduplication: each transaction_id is written to Silver at most once.

The Redis check in the producer only covers a 1-hour window, and Kafka/Spark can replay
messages after a failure (at-least-once). Silver therefore deduplicates again:
  1. inside the micro-batch (the same id can appear twice in one batch),
  2. against the table with an insert-only Delta MERGE (the id may already be in Silver).
Insert-only MERGE never updates or deletes rows, so it does not create deletion vectors.
"""
from pyspark.sql import DataFrame

DEDUP_KEY = "transaction_id"


def dedupe_batch(df: DataFrame) -> DataFrame:
    """Keeps one row per transaction_id inside a batch."""
    return df.dropDuplicates([DEDUP_KEY])


def merge_into_silver(batch_df: DataFrame, target_path: str) -> None:
    """Inserts rows whose transaction_id is not in the target yet. Safe to re-run with the same batch."""
    from delta.tables import DeltaTable

    spark = batch_df.sparkSession
    batch = dedupe_batch(batch_df)

    if not DeltaTable.isDeltaTable(spark, target_path):
        batch.write.format("delta").mode("append").save(target_path)
        return

    (DeltaTable.forPath(spark, target_path).alias("t")
        .merge(batch.alias("s"), f"t.{DEDUP_KEY} = s.{DEDUP_KEY}")
        .whenNotMatchedInsertAll()
        .execute())
