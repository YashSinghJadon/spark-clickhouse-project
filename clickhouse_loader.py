"""
clickhouse_loader.py
====================
Reads clean Parquet → loads into ClickHouse in batches.
"""

import clickhouse_connect
import pandas as pd
import math
import numpy as np

CH_HOST  = "localhost"
CH_PORT  = 8123
CH_DB    = "ecommerce"
CH_TABLE = "orders"
BATCH    = 50_000

print("=" * 60)
print("  CLICKHOUSE LOADER")
print("=" * 60)

client = clickhouse_connect.get_client(host=CH_HOST, port=CH_PORT)
print(f"\n  Connected to ClickHouse at {CH_HOST}:{CH_PORT}")

client.command(f"CREATE DATABASE IF NOT EXISTS {CH_DB}")
client.command(f"DROP TABLE IF EXISTS {CH_DB}.{CH_TABLE}")

client.command(f"""
    CREATE TABLE {CH_DB}.{CH_TABLE} (
        order_id          String,
        order_date        Date,
        customer_id       String,
        customer_name     Nullable(String),
        customer_email    Nullable(String),
        customer_age      Nullable(Int32),
        customer_gender   String,
        customer_city     String,
        customer_pincode  Nullable(String),
        product_id        String,
        product_name      Nullable(String),
        category          String,
        brand             Nullable(String),
        quantity          Int32,
        unit_price        Nullable(Float64),
        discount_pct      Float64,
        tax_pct           Nullable(Float64),
        final_amount      Nullable(Float64),
        status            String,
        payment_method    String,
        sales_channel     String,
        delivery_days     Int32,
        return_reason     Nullable(String),
        rating            Nullable(Float64),
        is_first_order    Nullable(Bool),
        promo_code_used   Nullable(Bool),
        warehouse_id      Nullable(String),
        revenue_tier      String,
        age_group         String,
        order_month       Int32,
        order_day         Int32,
        order_dow         String,
        order_month_name  String,
        is_discounted     Bool,
        is_returned       Bool,
        is_delivered      Bool
    )
    ENGINE = MergeTree()
    PARTITION BY toYYYYMM(order_date)
    ORDER BY (order_date, category, status)
    SETTINGS index_granularity = 8192
""")
print(f"  Table {CH_DB}.{CH_TABLE} created with MergeTree engine")

print("\n  Reading clean Parquet...")
df = pd.read_parquet("data/clean_orders.parquet")
print(f"  Loaded {len(df):,} rows into memory")

df["order_date"]    = pd.to_datetime(df["order_date"]).dt.date
df["customer_age"]  = df["customer_age"].astype("Int32")
df["order_month"]   = df["order_month"].astype("Int32")
df["order_day"]     = df["order_day"].astype("Int32")
df["delivery_days"] = df["delivery_days"].astype("Int32")
df["quantity"]      = df["quantity"].astype("Int32")

for col in ["is_first_order", "is_returned", "is_delivered", "is_discounted", "promo_code_used"]:
    df[col] = df[col].fillna(False).astype(bool)

STR_COLS = ["customer_name", "customer_email", "customer_pincode",
            "product_name", "brand", "return_reason", "warehouse_id"]

for col in STR_COLS:
    df[col] = df[col].apply(lambda x: None if (not isinstance(x, str)) else x)

print("  All nulls fixed")

total_batches = math.ceil(len(df) / BATCH)
print(f"\n  Inserting in {total_batches} batches of {BATCH:,} rows each...\n")

for i in range(total_batches):
    start = i * BATCH
    end   = min(start + BATCH, len(df))
    chunk = df.iloc[start:end].copy()
    client.insert_df(f"{CH_DB}.{CH_TABLE}", chunk)
    print(f"  Batch {i+1}/{total_batches}  ->  rows {start:,} to {end:,} inserted")

total = client.command(f"SELECT count() FROM {CH_DB}.{CH_TABLE}")
print(f"\n  Total rows in ClickHouse: {total:,}")

print("\n  Partition summary:")
result = client.query(f"""
    SELECT toYYYYMM(order_date) as month, count() as rows
    FROM {CH_DB}.{CH_TABLE}
    GROUP BY month ORDER BY month
""")
for row in result.result_rows:
    print(f"    {row[0]}  ->  {row[1]:,} rows")

print("\n  Top 5 cities by revenue:")
result = client.query(f"""
    SELECT customer_city, round(sum(final_amount), 2) as revenue
    FROM {CH_DB}.{CH_TABLE}
    WHERE final_amount IS NOT NULL
    GROUP BY customer_city
    ORDER BY revenue DESC
    LIMIT 5
""")
for row in result.result_rows:
    print(f"    {row[0]:<15}  {row[1]:>15,.2f}")

print("\n  Done! Next: Setup Superset dashboard!")
