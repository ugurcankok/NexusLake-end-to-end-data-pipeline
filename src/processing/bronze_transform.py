import sys
import os
import logging
from pyspark.sql import SparkSession

# Logging Configuration
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("BronzeIngest")

try:
    SRC_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
except NameError:  
    SRC_DIR = sys.argv[1]
sys.path.append(SRC_DIR)
try:
    from utils.helpers import (
        safe,
        LANDING_PATH,
        BRONZE_PATH, 
        CHECKPOINT_BRONZE
    )
except ImportError as e:
    logger.error(f"Helpers could not be imported. Path: {sys.path}. Error: {e}")
    raise

def run_bronze_streaming():
    logger.info("Spark session is starting...")
    
    spark = SparkSession.builder \
        .appName("Nexus-Bronze-Ingest") \
        .getOrCreate()

    # Kafka columns, as written by the Airflow landing task (src/ingestion/landing.py).
    landing_schema = "key binary, value binary, topic string, partition int, offset long, timestamp timestamp, timestampType int"
    columns = ["key", "value", "topic", "partition", "offset", "timestamp", "timestampType"]

    logger.info(f"Reading new landing files: {safe(LANDING_PATH)}")

    try:
        # File stream source: the checkpoint remembers which Parquet files were already processed.
        raw_df = spark.readStream \
            .schema(landing_schema) \
            .parquet(LANDING_PATH) \
            .select(*columns)

        logger.info(f"The write operation is starting (Delta Format). Target: {safe(BRONZE_PATH)}")

        query = raw_df.writeStream \
            .format("delta") \
            .outputMode("append") \
            .option("checkpointLocation", CHECKPOINT_BRONZE) \
            .trigger(availableNow=True) \
            .start(BRONZE_PATH)

        query.awaitTermination()
        logger.info("The write operation to the Bronze tier was successfully completed.")

    except Exception as e:
        logger.error(f"An error occurred during the bronze transformation: {str(e)}")
        raise

if __name__ == "__main__":
    run_bronze_streaming()