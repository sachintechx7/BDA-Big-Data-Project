from pyspark.sql import SparkSession
from pyspark.sql.functions import *

# ==========================================================
# Create Spark Session with Hive Support
# ==========================================================

spark = SparkSession.builder \
    .appName("Customer Master Preprocessing") \
    .enableHiveSupport() \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# ==========================================================
# Read Customer CSV
# ==========================================================

df = spark.read.csv(
    "file:///home/talentum/Big_data_project/Customer_Final_Project.csv",
    header=True,
    inferSchema=True
)

print("======================================")
print("Customer Master Loaded Successfully")
print("Rows Before :", df.count())
print("======================================")

# ==========================================================
# Remove Duplicate Customers
# ==========================================================

before = df.count()

df = df.dropDuplicates(["cc_num"])

after = df.count()

print("Duplicate Customers Removed :", before - after)

# ==========================================================
# Remove NULL Customer IDs
# ==========================================================

df = df.filter(col("cc_num").isNotNull())

# ==========================================================
# Fill Missing Values
# ==========================================================

df = df.fillna({
    "first": "Unknown",
    "last": "Unknown",
    "gender": "Unknown",
    "street": "Unknown",
    "city": "Unknown",
    "state": "Unknown",
    "job": "Unknown"
})

# ==========================================================
# Convert DOB
# ==========================================================

df = df.withColumn(
    "dob",
    to_date(col("dob"), "yyyy-MM-dd")
)

# ==========================================================
# Create Customer Name
# ==========================================================

df = df.withColumn(
    "customer_name",
    concat_ws(" ", col("first"), col("last"))
)

# ==========================================================
# Create Risk Level
# ==========================================================

df = df.withColumn(
    "risk_level",
    when(col("city_pop") >= 500000, "HIGH")
    .when(col("city_pop") >= 100000, "MEDIUM")
    .otherwise("LOW")
)

# ==========================================================
# Cast Data Types
# ==========================================================

df = df.withColumn("cc_num", col("cc_num").cast("string")) \
       .withColumn("zip", col("zip").cast("bigint")) \
       .withColumn("city_pop", col("city_pop").cast("bigint")) \
       .withColumn("lat", col("lat").cast("double")) \
       .withColumn("long", col("long").cast("double"))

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
# Drop Existing Table
# ==========================================================

spark.sql("DROP TABLE IF EXISTS customer_master")

# ==========================================================
# HDFS Location
# ==========================================================

hdfs_path = "/fraud_project/customer_master"

# ==========================================================
# Delete Old HDFS Folder
# ==========================================================

fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(
    spark._jsc.hadoopConfiguration()
)

path = spark._jvm.org.apache.hadoop.fs.Path(hdfs_path)

if fs.exists(path):
    fs.delete(path, True)

# ==========================================================
# Save Clean Data as Parquet in HDFS
# ==========================================================

df.write \
    .mode("overwrite") \
    .format("parquet") \
    .save(hdfs_path)

# ==========================================================
# Create External Hive Table
# ==========================================================

spark.sql(f"""
CREATE EXTERNAL TABLE customer_master(
    cc_num STRING,
    first STRING,
    last STRING,
    gender STRING,
    street STRING,
    city STRING,
    state STRING,
    zip BIGINT,
    lat DOUBLE,
    long DOUBLE,
    city_pop BIGINT,
    job STRING,
    dob DATE,
    customer_name STRING,
    risk_level STRING
)
STORED AS PARQUET
LOCATION '{hdfs_path}'
""")

# ==========================================================
# Verification
# ==========================================================

print("\n======================================")
print("Customer Master Stored Successfully")
print("Database : fraud_db")
print("Table    : customer_master")
print("Type     : EXTERNAL TABLE")
print("Location : /fraud_project/customer_master")
print("======================================")

spark.sql("SHOW TABLES").show()

spark.sql("SELECT COUNT(*) FROM customer_master").show()

spark.stop()
