from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as spark_sum, avg, dense_rank
from pyspark.sql.window import Window
import yaml

# Load Config
config_path = "/home/jovyan/work/configs/ecomm_prod.yml"
with open(config_path, "r") as f:
    config = yaml.safe_load(f)

seller_catalog_path = config["recommendation"]["seller_catalog_hudi"]
company_sales_path = config["recommendation"]["company_sales_hudi"]
competitor_sales_path = config["recommendation"]["competitor_sales_hudi"]
output_path = config["recommendation"]["output_csv"]

spark = (
    SparkSession.builder
    .appName("Top Seller Recommendation Engine")
    .getOrCreate()
)

print("\n✅ Spark Session Initialized")

# ------------------ Load Silver Data ------------------ #
seller_catalog_df = spark.read.parquet(seller_catalog_path)
company_sales_df = spark.read.parquet(company_sales_path)
competitor_sales_df = spark.read.parquet(competitor_sales_path)

print("\n📥 Silver Data Loaded")

# ------------------ Aggregate Internal Sales ------------------ #
company_top = (
    company_sales_df.groupBy("item_id")
    .agg(spark_sum("units_sold").alias("company_total_units"))
)

# ------------------ Aggregate Competitor Sales ------------------ #
competitor_top = (
    competitor_sales_df.groupBy("item_id")
    .agg(spark_sum("units_sold").alias("competitor_total_units"))
)

# ------------------ Combine Market Demand ------------------ #
market_demand = (
    company_top.join(competitor_top, "item_id", "outer")
    .fillna(0)
    .withColumn("total_units_sold",
                col("company_total_units") + col("competitor_total_units"))
)

# ------------------ Join With Product Metadata ------------------ #
product_info = seller_catalog_df.select("item_id", "item_name", "category", "marketplace_price").dropDuplicates(["item_id"])

recommendation_base = market_demand.join(product_info, "item_id")

# ------------------ Rank Top Items Per Category ------------------ #
windowSpec = Window.partitionBy("category").orderBy(col("total_units_sold").desc())

ranked_items = recommendation_base.withColumn("rank", dense_rank().over(windowSpec))
top_items = ranked_items.filter(col("rank") <= 10)

# ------------------ Exclude Items Seller Already Sells ------------------ #
seller_items = seller_catalog_df.select("seller_id", "item_id").distinct()

recommendations = (
    seller_items.select("seller_id").distinct()
    .crossJoin(top_items)
    .join(seller_items, ["seller_id", "item_id"], "left_anti")
)

# ------------------ Estimate Revenue ------------------ #
recommendations = recommendations.withColumn(
    "expected_revenue",
    col("total_units_sold") * col("marketplace_price")
)

# ------------------ Write Output to Gold Layer ------------------ #
recommendations.select(
    "seller_id", "item_id", "item_name", "category",
    "marketplace_price", "total_units_sold", "expected_revenue"
).coalesce(1).write.mode("overwrite").option("header", True).csv(output_path)

print(f"\n🏁 Recommendations Generated Successfully!")
print(f"📂 Output Saved To: {output_path}\n")

spark.stop()

