from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import yaml

# -------------------------
# Load Config
# -------------------------
with open("configs/app_config.yaml", "r") as f:
    app_config = yaml.safe_load(f)

BRONZE_PATH = app_config["paths"]["bronze_path"] + "/orders"
CHECKPOINT_PATH = app_config["paths"]["checkpoint_path"] + "/bronze_orders"
WATERMARK_DELAY = app_config["streaming"]["watermark_delay"]
TRIGGER_INTERVAL = app_config["streaming"]["trigger_interval"]

# -------------------------
# Create Spark Session
# -------------------------
spark = (
    SparkSession.builder
    .appName("RetailBronzeStream")
    .config("spark.sql.shuffle.partitions", "200")
    .config("spark.sql.streaming.schemaInference", "true")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# -------------------------
# Define Event Schema
# -------------------------
event_schema = StructType([
    StructField("event_id", StringType()),
    StructField("event_time", StringType()),
    StructField("order_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("store_id", StringType()),
    StructField("amount", DoubleType()),
    StructField("currency", StringType()),
    StructField("event_type", StringType())
])

# -------------------------
# Read Kafka Stream
# -------------------------
# load kafka configuration so that the bootstrap servers are environment-agnostic
with open("configs/kafka_config.yaml", "r") as f:
    kafka_conf = yaml.safe_load(f)
BOOTSTRAP_SERVERS = kafka_conf.get("bootstrap_servers", "localhost:9092")
TOPIC = kafka_conf.get("topics", {}).get("orders", "retail.orders")

kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .load()
)

# -------------------------
# Parse JSON
# -------------------------
parsed_df = (
    kafka_df
    .selectExpr("CAST(value AS STRING)")
    .select(from_json(col("value"), event_schema).alias("data"))
    .select("data.*")
)

# -------------------------
# Add Metadata + Watermark
# -------------------------
bronze_df = (
    parsed_df
    .withColumn("event_timestamp", to_timestamp("event_time"))
    .withColumn("event_date", to_date(col("event_timestamp")))
    .withColumn("ingestion_timestamp", current_timestamp())
    .withWatermark("event_timestamp", WATERMARK_DELAY)
)

# -------------------------
# Write to Delta (Bronze)
# -------------------------
query = (
    bronze_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT_PATH)
    .partitionBy("event_date")
    .trigger(processingTime=TRIGGER_INTERVAL)
    .start(BRONZE_PATH)
)

query.awaitTermination()