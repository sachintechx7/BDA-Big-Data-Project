from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

# ==========================================================
# Spark Session
# ==========================================================

spark = SparkSession.builder \
    .appName("Fraud_Streaming_Consumer") \
    .enableHiveSupport() \
    .config("spark.sql.warehouse.dir", "/user/hive/warehouse") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# ==========================================================
# Load Historical Metrics
# ==========================================================

print("Loading Historical Metrics...")

historical_metrics = spark.sql("""

SELECT
    cc_num,
    AVG(amt) AS avg_historical_amt
FROM fraud_db.historical_transactions
GROUP BY cc_num

""")

# ==========================================================
# Read Kafka Stream
# ==========================================================

kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "big_data_project") \
    .option("startingOffsets", "latest") \
    .option("failOnDataLoss", "false") \
    .load()

# ==========================================================
# Convert Kafka JSON
# ==========================================================

kafka_string = kafka_df.selectExpr(
    "CAST(value AS STRING) AS json_payload"
)

# ==========================================================
# Kafka Schema
# ==========================================================

schema = StructType([

    StructField("trans_date_trans_time", StringType(), True),
    StructField("cc_num", StringType(), True),
    StructField("merchant", StringType(), True),
    StructField("category", StringType(), True),
    StructField("amt", DoubleType(), True),
    StructField("merch_lat", DoubleType(), True),
    StructField("merch_long", DoubleType(), True),
    StructField("trans_num", StringType(), True),
    StructField("unix_time", LongType(), True)

])

# ==========================================================
# Parse JSON
# ==========================================================

stream_df = kafka_string \
    .withColumn("data", from_json(col("json_payload"), schema)) \
    .select("data.*") \
    .withColumn(
        "trans_date_trans_time",
        to_timestamp("trans_date_trans_time")
    )

stream_df = stream_df.filter(
    col("trans_date_trans_time").isNotNull()
)

# ==========================================================
# Join with Historical Metrics
# ==========================================================

joined_df = stream_df.join(
    historical_metrics,
    "cc_num",
    "inner"
)

# ==========================================================
# Fraud Detection
# ==========================================================

processed_df = (

    joined_df

    .withColumn(
        "is_10x_spending",
        when(
            col("amt") >= col("avg_historical_amt") * 10,
            1
        ).otherwise(0)
    )

    .withColumn(
        "is_large_amount",
        when(
            col("amt") > 1000,
            1
        ).otherwise(0)
    )

    .withColumn(
        "fraud_type",
        when(
            col("is_10x_spending") == 1,
            "10X_SPENDING_FRAUD"
        )
        .when(
            col("is_large_amount") == 1,
            "LARGE_AMOUNT_FRAUD"
        )
        .otherwise("NONE")
    )

    .withColumn(
        "is_fraud",
        when(
            col("fraud_type") == "NONE",
            "NONE"
        ).otherwise("FRAUD")
    )

    .select(

        "trans_date_trans_time",
        "cc_num",
        "merchant",
        "category",
        "amt",
        "merch_lat",
        "merch_long",
        "trans_num",
        "unix_time",

        "avg_historical_amt",
        "is_10x_spending",
        "is_large_amount",
        "fraud_type",
        "is_fraud"

    )

)

# ==========================================================
# HDFS Output
# ==========================================================

output_path = "/fraud_project/live_transactions"

checkpoint_path = "/fraud_project/checkpoints/live_transactions"

# ==========================================================
# Write Stream to HDFS
# ==========================================================

query = processed_df.writeStream \
    .format("parquet") \
    .outputMode("append") \
    .option("path", output_path) \
    .option("checkpointLocation", checkpoint_path) \
    .trigger(processingTime="5 seconds") \
    .start()

# ==========================================================
# Console Output
# ==========================================================

console = processed_df.writeStream \
    .format("console") \
    .outputMode("append") \
    .option("truncate", False) \
    .trigger(processingTime="5 seconds") \
    .start()

# ==========================================================
# Create Database
# ==========================================================

spark.sql("CREATE DATABASE IF NOT EXISTS fraud_db")

# ==========================================================
# Create Hive Table
# ==========================================================

spark.sql("""

CREATE EXTERNAL TABLE IF NOT EXISTS fraud_db.live_transactions(

trans_date_trans_time TIMESTAMP,
cc_num STRING,
merchant STRING,
category STRING,
amt DOUBLE,
merch_lat DOUBLE,
merch_long DOUBLE,
trans_num STRING,
unix_time BIGINT,

avg_historical_amt DOUBLE,
is_10x_spending INT,
is_large_amount INT,
fraud_type STRING,
is_fraud STRING

)

STORED AS PARQUET

LOCATION '/fraud_project/live_transactions'

""")

print("=======================================")
print("Kafka Consumer Started Successfully")
print("Streaming data to HDFS...")
print("Hive Table : fraud_db.live_transactions")
print("=======================================")

spark.streams.awaitAnyTermination()
