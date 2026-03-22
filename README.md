# Spark + ClickHouse + Superset — 1M Record Dashboard Project

End-to-end data engineering pipeline: dirty CSV → PySpark cleaning → ClickHouse → Apache Superset dashboard.

---

## Project Structure

```
spark-clickhouse-project/
├── generate_data.py        # 1M dirty e-commerce records (27 columns)
├── spark_clean.py          # PySpark cleaning + transformation
├── clickhouse_loader.py    # Clean data → ClickHouse (MergeTree)
├── requirements.txt
└── data/
    ├── raw_orders.csv      # Dirty CSV (gitignored)
    └── clean_orders.parquet# Cleaned Parquet (gitignored)
```

---

## Setup (macOS M1/M2)

### Prerequisites
```bash
brew install openjdk@11
echo 'export JAVA_HOME="/opt/homebrew/opt/openjdk@11"' >> ~/.zshrc
source ~/.zshrc

python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### ClickHouse (Docker)
```bash
docker run -d \
  --name clickhouse-server \
  -p 8123:8123 -p 9000:9000 \
  --ulimit nofile=262144:262144 \
  clickhouse/clickhouse-server:latest
```

### Apache Superset (Docker)
```bash
docker run -d --name superset -p 8088:8088 \
  -e "SUPERSET_SECRET_KEY=spark-clickhouse-secret" \
  apache/superset:latest

docker exec -it superset superset fab create-admin \
  --username admin --firstname Admin --lastname User \
  --email admin@admin.com --password admin123

docker exec -it superset superset db upgrade
docker exec -it superset superset init
docker exec -it superset pip install clickhouse-connect
docker restart superset
```

---

## Run Order

```bash
python generate_data.py
python spark_clean.py
python clickhouse_loader.py
```

---

## Superset Dashboard Setup

1. Open http://localhost:8088 → login admin/admin123
2. Settings → Database Connections → + Database
3. Select ClickHouse Connect
4. Connection string: `clickhousedb://localhost:8123/ecommerce`
5. Test → Save
6. Create charts using `ecommerce.orders` table

### Recommended Charts
| Chart | Type | Metrics |
|---|---|---|
| Daily Revenue | Line chart | SUM(final_amount) by order_date |
| Revenue by Category | Bar chart | SUM(final_amount) by category |
| Order Status | Pie chart | COUNT(*) by status |
| Top Cities | Bar chart | SUM(final_amount) by customer_city |
| Payment Methods | Pie chart | COUNT(*) by payment_method |
| Revenue Tier | Bar chart | COUNT(*) by revenue_tier |
| Age Group Spend | Bar chart | SUM(final_amount) by age_group |
| Sales Channel | Pie chart | COUNT(*) by sales_channel |

---

## Cleaning Done by PySpark

| Issue | Fix |
|---|---|
| Inconsistent status casing | UPPER + whitelist filter |
| Mixed payment formats (upi/UPI/Upi) | Standardized to UPI/COD/etc |
| Mixed gender formats (M/Male/MALE) | Standardized to Male/Female/Other |
| Negative/zero prices | Set to NULL |
| Invalid ages (<18 or >100) | Set to NULL |
| Null order_id | Dropped |
| Duplicate order_ids | Deduplicated |
| Derived columns | revenue_tier, age_group, order_month, order_dow |

---

## Tech Stack
- Apache Spark 3.5.1 + PySpark
- ClickHouse (MergeTree, partitioned by month)
- Apache Superset
- Docker
- Python 3.11+ / macOS M1
