from pyspark.sql import SparkSession
from pyspark.sql.functions import *

# ==========================================================
# Create Spark Session
# ==========================================================

spark = SparkSession.builder \
    .appName("Fraud Historical Preprocessing") \
    .enableHiveSupport() \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# ==========================================================
# Read CSV
# ==========================================================

df = spark.read.csv(
    "file:///home/talentum/Big_data_project/Historical_data_Final_project.csv",
    header=True,
    inferSchema=True
)

print("====================================")
print("Rows Before :", df.count())
print("====================================")

# ==========================================================
# Remove Duplicate Transactions
# ==========================================================

before = df.count()

df = df.dropDuplicates(["trans_num"])

after = df.count()

print("Duplicate Rows Removed :", before - after)

# ==========================================================
# Remove NULL Transaction Number
# ==========================================================

df = df.filter(col("trans_num").isNotNull())

# ==========================================================
# Fill Merchant
# ==========================================================

df = df.fillna({
    "merchant": "Unknown"
})

# ==========================================================
# Fill Category with Mode
# ==========================================================

mode_category = (
    df.groupBy("category")
      .count()
      .orderBy(desc("count"))
      .first()[0]
)

df = df.fillna({
    "category": mode_category
})

# ==========================================================
# Fill Merchant Latitude & Longitude using Median
# ==========================================================

median_lat = df.approxQuantile("merch_lat", [0.5], 0.01)[0]
median_long = df.approxQuantile("merch_long", [0.5], 0.01)[0]

df = df.fillna({
    "merch_lat": median_lat,
    "merch_long": median_long
})

# ==========================================================
# Convert Timestamp
# ==========================================================

df = df.withColumn(
    "trans_date_trans_time",
    to_timestamp(col("trans_date_trans_time"))
)

# ==========================================================
# Remove Invalid Timestamp Rows
# ==========================================================

before_ts = df.count()

df = df.filter(col("trans_date_trans_time").isNotNull())

after_ts = df.count()

print("Invalid Timestamp Rows Removed :", before_ts - after_ts)

# ==========================================================
# Explicit Type Casting
# ==========================================================

df = df.withColumn(
        "cc_num",
        col("cc_num").cast("string")
    ) \
    .withColumn(
        "merchant",
        col("merchant").cast("string")
    ) \
    .withColumn(
        "category",
        col("category").cast("string")
    ) \
    .withColumn(
        "amt",
        col("amt").cast("double")
    ) \
    .withColumn(
        "merch_lat",
        col("merch_lat").cast("double")
    ) \
    .withColumn(
        "merch_long",
        col("merch_long").cast("double")
    ) \
    .withColumn(
        "trans_num",
        col("trans_num").cast("string")
    ) \
    .withColumn(
        "unix_time",
        col("unix_time").cast("long")
    ) \
    .withColumn(
        "is_fraud",
        col("is_fraud").cast("int")
    )

# ==========================================================
# Fraud Type
# ==========================================================

df = df.withColumn(
    "fraud_type",
    when(col("is_fraud") == 1, "FRAUD")
    .otherwise("NONE")
)

# ==========================================================
# Print Final Schema
# ==========================================================

print("\nFinal Schema")

df.printSchema()

# ==========================================================
# Remaining NULL Values
# ==========================================================

print("\nRemaining NULL Values")

df.select([
    count(when(col(c).isNull(), c)).alias(c)
    for c in df.columns
]).show()

# ==========================================================
# Create Database
# ==========================================================

spark.sql("CREATE DATABASE IF NOT EXISTS fraud_db")
spark.sql("USE fraud_db")

# ==========================================================
# Remove Existing Hive Table
# ==========================================================

spark.sql("DROP TABLE IF EXISTS historical_transactions")

# ==========================================================
# HDFS Path
# ==========================================================

hdfs_path = "/fraud_project/historical_transactions"

# ==========================================================
# Save Parquet
# ==========================================================

df.write \
    .mode("overwrite") \
    .format("parquet") \
    .save(hdfs_path)

print("Historical Data Saved To HDFS")

# ==========================================================
# Create External Hive Table
# ==========================================================

spark.sql(f"""
CREATE EXTERNAL TABLE historical_transactions(
    trans_date_trans_time TIMESTAMP,
    cc_num STRING,
    merchant STRING,
    category STRING,
    amt DOUBLE,
    merch_lat DOUBLE,
    merch_long DOUBLE,
    trans_num STRING,
    unix_time BIGINT,
    is_fraud INT,
    fraud_type STRING
)
STORED AS PARQUET
LOCATION '{hdfs_path}'
""")

# ==========================================================
# Verify
# ==========================================================

spark.sql("SHOW TABLES").show()

spark.sql("SELECT COUNT(*) FROM historical_transactions").show()

print("========================================")
print("Historical Data Stored Successfully")
print("Database : fraud_db")
print("Table    : historical_transactions")
print("Location : /fraud_project/historical_transactions")
print("========================================")

spark.stop()
