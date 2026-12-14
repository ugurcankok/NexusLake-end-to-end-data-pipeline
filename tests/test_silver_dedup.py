"""Silver deduplication: in-batch dedupe (needs pyspark) and MERGE against the table (needs delta-spark)."""
import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from processing.silver_dedup import dedupe_batch, merge_into_silver  # noqa: E402

SCHEMA = "transaction_id string, customer_id int, amount double, currency string, timestamp long"


@pytest.fixture(scope="module")
def spark():
    builder = (SparkSession.builder.master("local[1]").appName("silver-dedup-tests")
               .config("spark.ui.enabled", "false")
               .config("spark.sql.shuffle.partitions", "1"))
    try:
        from delta import configure_spark_with_delta_pip
        builder = configure_spark_with_delta_pip(
            builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                   .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    except ImportError:
        pass
    s = builder.getOrCreate()
    yield s
    s.stop()


def _df(spark, ids):
    return spark.createDataFrame([(i, 1, 10.0, "USD", 1_765_000_000_000) for i in ids], SCHEMA)


def test_dedupe_batch_keeps_one_row_per_id(spark):
    out = dedupe_batch(_df(spark, ["a", "a", "b"]))
    assert sorted(r.transaction_id for r in out.collect()) == ["a", "b"]


def test_merge_is_idempotent(spark, tmp_path):
    pytest.importorskip("delta")
    target = str(tmp_path / "silver")

    merge_into_silver(_df(spark, ["a", "b", "b"]), target)   # first run creates the table
    merge_into_silver(_df(spark, ["b", "c"]), target)        # b already exists
    merge_into_silver(_df(spark, ["b", "c"]), target)        # replay of the same batch

    ids = sorted(r.transaction_id for r in spark.read.format("delta").load(target).collect())
    assert ids == ["a", "b", "c"]
