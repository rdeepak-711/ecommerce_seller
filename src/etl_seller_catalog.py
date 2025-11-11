import sys
import yaml
from pyspark.sql import SparkSession
from pyspark.sql.functions import trim, col, initcap, when, lit
from pyspark.sql.types import DoubleType, IntegerType

# Read config path from args
config_path = "/home/jovyan/work/configs/ecomm_prod.yml"

# Load YAML config
with open(config_path, "r") as f:
    config = yaml.safe_load(f)

input_path = config["seller_catalog"]["input_path"]
silver_path = config["seller_catalog"]["hudi_output_path"]
quarantine_path = config["seller_catalog"]["quarantine_path"]

# Initialize Spark
spark = SparkSession.builder \
    .appName("ETL Seller Catalog") \
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
    .getOrCreate()

print("\n✅ Spark Session Initialized\n")

# ===========================
# Load Raw Seller Catalog Data
# ===========================
df = spark.read.option("header", True).csv(input_path)

print("\n📥 Loaded Raw Data:")
df.show(truncate=False)

# ===========================
# Data Cleaning
# ===========================

# Trim whitespace from string fields
cols_to_trim = ["seller_id", "item_id", "item_name", "category"]
for c in cols_to_trim:
    df = df.withColumn(c, trim(col(c)))

# Normalize item_name → Title Case, category → Proper capitalization
df = df.withColumn("item_name", initcap(col("item_name")))
df = df.withColumn("category", initcap(col("category")))

# Convert price and quantity to numeric
df = df.withColumn("marketplace_price", col("marketplace_price").cast(DoubleType()))
df = df.withColumn("stock_qty", col("stock_qty").cast(IntegerType()))

print("\n🧹 After Cleaning:")
df.show(truncate=False)

# ===========================
# Data Quality (DQ) Rules
# ===========================

from pyspark.sql.functions import when

# Add dq_failure_reason column
df = df.withColumn(
    "dq_failure_reason",
    when(col("seller_id").isNull(), lit("missing_seller_id"))
    .when(col("item_id").isNull(), lit("missing_item_id"))
    .when(col("marketplace_price").isNull(), lit("missing_price"))
    .when(col("marketplace_price") < 0, lit("negative_price"))
    .when(col("stock_qty").isNull(), lit("missing_stock_qty"))
    .when(col("stock_qty") < 0, lit("negative_stock_qty"))
    .when(col("item_name").isNull(), lit("missing_item_name"))
    .when(col("category").isNull(), lit("missing_category"))
    .otherwise(lit("OK"))
)

# Split into valid and invalid records
valid_df = df.filter(col("dq_failure_reason") == "OK").drop("dq_failure_reason")
quarantine_df = df.filter(col("dq_failure_reason") != "OK")

print("\n✅ Valid Records:")
valid_df.show(truncate=False)

print("\n🚨 Quarantined Records:")
quarantine_df.show(truncate=False)

# Save quarantine data (as CSV for now)
quarantine_df.write.mode("overwrite").option("header", True).csv(quarantine_path)

print(f"\n🚨 Quarantine Output Written To: {quarantine_path}")

# ===========================
# Write Valid Records to Silver Layer
# (Parquet locally, will switch to HUDI on EMR)
# ===========================

valid_df.write.mode("overwrite").parquet(silver_path)

print(f"\n✅ Cleaned Seller Catalog Written To Silver Layer: {silver_path}")

spark.stop()
print("\n🏁 ETL Seller Catalog Completed Successfully!\n")

