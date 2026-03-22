"""
spark_clean.py
==============
PySpark — reads dirty CSV, cleans + transforms, saves clean Parquet.

Cleaning steps:
  1. Drop rows with null order_id (primary key)
  2. Standardize all string columns (UPPER/LOWER → consistent)
  3. Fix corrupt numbers (negative prices, impossible ages)
  4. Fill nulls with sensible defaults
  5. Derive new columns: revenue_tier, age_group, month, day_of_week
  6. Deduplicate on order_id

Run: python spark_clean.py
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType

spark = (
    SparkSession.builder
    .appName("EcommerceClean")
    .master("local[*]")
    .config("spark.driver.memory", "4g")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

print("=" * 60)
print("  SPARK CLEANING PIPELINE")
print("=" * 60)

print("\n  Loading dirty CSV...")
raw = spark.read.csv("data/raw_orders.csv", header=True, inferSchema=True)
raw_count = raw.count()
print(f"  Raw rows: {raw_count:,}")

print("\n  Null counts per column (top dirty ones):")
null_counts = []
for col in raw.columns:
    nc = raw.filter(F.col(col).isNull()).count()
    if nc > 0:
        null_counts.append((col, nc))
null_counts.sort(key=lambda x: -x[1])
for col, nc in null_counts[:8]:
    print(f"    {col:<25} {nc:>8,} nulls ({nc/raw_count*100:.1f}%)")

print("\n  Cleaning...")

clean = (
    raw
    .filter(F.col("order_id").isNotNull())
    .dropDuplicates(["order_id"])

    .withColumn("order_date",
        F.to_date(F.col("order_date"), "yyyy-MM-dd"))
    .filter(F.col("order_date").isNotNull())

    .withColumn("status",
        F.upper(F.trim(F.col("status"))))
    .withColumn("status",
        F.when(F.col("status").isin(["DELIVERED","SHIPPED","PENDING","CANCELLED","RETURNED"]),
               F.col("status"))
        .otherwise("UNKNOWN"))

    .withColumn("payment_method",
        F.initcap(F.trim(F.lower(F.col("payment_method")))))
    .withColumn("payment_method",
        F.when(F.col("payment_method").isin(["Upi"]), "UPI")
        .when(F.col("payment_method").isin(["Cod"]), "COD")
        .when(F.col("payment_method").isNull(), "Unknown")
        .otherwise(F.col("payment_method")))

    .withColumn("customer_gender",
        F.upper(F.trim(F.col("customer_gender"))))
    .withColumn("customer_gender",
        F.when(F.col("customer_gender").isin(["M","MALE"]), "Male")
        .when(F.col("customer_gender").isin(["F","FEMALE"]), "Female")
        .when(F.col("customer_gender") == "OTHER", "Other")
        .otherwise("Unknown"))

    .withColumn("customer_city",
        F.initcap(F.trim(F.lower(F.col("customer_city")))))
    .withColumn("customer_city",
        F.when(F.col("customer_city").isNull(), "Unknown")
        .otherwise(F.col("customer_city")))

    .withColumn("sales_channel",
        F.initcap(F.trim(F.lower(F.col("sales_channel")))))
    .withColumn("sales_channel",
        F.when(F.col("sales_channel").isNull(), "Unknown")
        .otherwise(F.col("sales_channel")))

    .withColumn("category",
        F.when(F.col("category").isNull(), "Unknown")
        .otherwise(F.col("category")))

    .withColumn("unit_price",
        F.when((F.col("unit_price").isNull()) | (F.col("unit_price") <= 0), None)
        .otherwise(F.col("unit_price").cast(DoubleType())))
    .withColumn("final_amount",
        F.when((F.col("final_amount").isNull()) | (F.col("final_amount") <= 0), None)
        .otherwise(F.col("final_amount").cast(DoubleType())))
    .withColumn("quantity",
        F.when((F.col("quantity").isNull()) | (F.col("quantity") <= 0), 1)
        .otherwise(F.col("quantity").cast(IntegerType())))
    .withColumn("discount_pct",
        F.when((F.col("discount_pct").isNull()) | (F.col("discount_pct") < 0), 0.0)
        .otherwise(F.col("discount_pct").cast(DoubleType())))
    .withColumn("customer_age",
        F.when((F.col("customer_age").isNull()) | (F.col("customer_age") < 18) | (F.col("customer_age") > 100), None)
        .otherwise(F.col("customer_age").cast(IntegerType())))
    .withColumn("rating",
        F.when((F.col("rating").isNull()) | (F.col("rating") < 1) | (F.col("rating") > 5), None)
        .otherwise(F.col("rating").cast(DoubleType())))
    .withColumn("delivery_days",
        F.when((F.col("delivery_days").isNull()) | (F.col("delivery_days") < 0), 0)
        .otherwise(F.col("delivery_days").cast(IntegerType())))

    .withColumn("revenue_tier",
        F.when(F.col("final_amount") < 500,   "Low")
        .when(F.col("final_amount") < 5000,   "Medium")
        .when(F.col("final_amount") < 20000,  "High")
        .when(F.col("final_amount").isNotNull(), "Premium")
        .otherwise("Unknown"))

    .withColumn("age_group",
        F.when(F.col("customer_age") < 25,  "18-24")
        .when(F.col("customer_age") < 35,  "25-34")
        .when(F.col("customer_age") < 45,  "35-44")
        .when(F.col("customer_age") < 55,  "45-54")
        .when(F.col("customer_age").isNotNull(), "55+")
        .otherwise("Unknown"))

    .withColumn("order_month",    F.month("order_date"))
    .withColumn("order_day",      F.dayofmonth("order_date"))
    .withColumn("order_dow",      F.date_format("order_date", "EEEE"))
    .withColumn("order_month_name", F.date_format("order_date", "MMMM"))

    .withColumn("is_discounted",  F.col("discount_pct") > 0)
    .withColumn("is_returned",    F.col("status") == "RETURNED")
    .withColumn("is_delivered",   F.col("status") == "DELIVERED")
)

clean_count = clean.count()
print(f"  Clean rows : {clean_count:,}")
print(f"  Dropped    : {raw_count - clean_count:,} rows")

print("\n  Sample clean data:")
clean.select("order_id","order_date","status","payment_method",
             "customer_gender","customer_city","final_amount",
             "revenue_tier","age_group").show(5, truncate=False)

print("  Saving clean Parquet...")
clean.write.mode("overwrite").parquet("data/clean_orders.parquet")
print(f"  Saved → data/clean_orders.parquet")

print("\n  Status distribution after cleaning:")
clean.groupBy("status").count().orderBy(F.desc("count")).show(truncate=False)

print("\n  Payment method after standardization:")
clean.groupBy("payment_method").count().orderBy(F.desc("count")).show(truncate=False)

print("\n  Next: python clickhouse_loader.py")
spark.stop()
