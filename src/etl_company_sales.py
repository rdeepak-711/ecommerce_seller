import yaml
from pyspark.sql import SparkSession
from pyspark.sql.functions import trim, col, when, lit
from pyspark.sql.types import DoubleType, IntegerType

config_path = "/home/jovyan/work/configs/ecomm_prod.yml"
with open(config_path, "r") as f:
    config = yaml.safe_load(f)

input_path = config["company_sales"]["input_path"]
silver_path = config["company_sales"]["hudi_output_path"]
quarantine_path = config["company_sales"]["quarantine_path"]

spark = SparkSession.builder \
    .appName("ETL Company Sales") \
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
    .getOrCreate()

print("\n✅ Spark Session Initialized\n")

df = spark.read.option("header", True).csv(input_path)

# Clean columns
df = df.withColumn("item_id", trim(col("item_id"))) \
       .withColumn("sale_date", trim(col("sale_date"))) \
       .withColumn("units_sold", col("units_sold").cast(IntegerType())) \
       .withColumn("revenue", col("revenue").cast(DoubleType()))

# DQ validation
df = df.withColumn(
    "dq_failure_reason",
    when(col("item_id").isNull(), lit("missing_item_id"))
    .when(col("sale_date").isNull(), lit("missing_sale_date"))
    .when(col("units_sold").isNull(), lit("missing_units_sold"))
    .when(col("units_sold") < 0, lit("negative_units_sold"))
    .when(col("revenue").isNull(), lit("missing_revenue"))
    .when(col("revenue") < 0, lit("negative_revenue"))
    .otherwise(lit("OK"))
)

valid_df = df.filter(col("dq_failure_reason") == "OK").drop("dq_failure_reason")
quarantine_df = df.filter(col("dq_failure_reason") != "OK")

# Write
quarantine_df.write.mode("overwrite").option("header", True).csv(quarantine_path)
valid_df.write.mode("overwrite").parquet(silver_path)

print("\n✅ Company Sales ETL Completed Successfully")
spark.stop()

