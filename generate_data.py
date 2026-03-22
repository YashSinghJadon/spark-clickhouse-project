"""
generate_data.py
================
Generates 1,000,000 dirty e-commerce records — intentionally messy:
- Nulls, wrong formats, duplicates, inconsistent strings
- 27 columns for rich dashboard insights

Run: python generate_data.py
"""

import csv
import random
import os
from faker import Faker

fake = Faker("en_IN")
random.seed(42)
Faker.seed(42)

OUTPUT_DIR  = "data"
ORDERS_FILE = os.path.join(OUTPUT_DIR, "raw_orders.csv")
TOTAL_ROWS  = 1_000_000

CATEGORIES     = ["Electronics", "Clothing", "Books", "Home & Kitchen", "Sports", "Beauty", "Toys", "Grocery"]
STATUSES       = ["DELIVERED", "delivered", "Delivered", "SHIPPED", "shipped", "PENDING", "CANCELLED", "cancelled", "RETURNED", None]
PAYMENTS       = ["UPI", "upi", "Credit Card", "credit card", "CREDIT CARD", "Debit Card", "COD", "cod", "Wallet", "Net Banking", None]
CITIES         = ["Mumbai", "Delhi", "Bangalore", "BANGALORE", "bangalore", "Hyderabad", "Chennai", "Kolkata", "Pune", "PUNE", "Ahmedabad", "Jaipur", "Lucknow", "Surat", "Nagpur"]
GENDERS        = ["Male", "MALE", "male", "M", "Female", "FEMALE", "female", "F", "Other", None]
CHANNELS       = ["App", "APP", "app", "Website", "website", "WEBSITE", "Store", "store", None]
RETURN_REASONS = ["Defective", "Wrong item", "Not as described", "Changed mind", None]
DATES          = [
    "2024-01-01", "2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05",
    "2024-02-01", "2024-02-02", "2024-02-14",
    "2024-03-10", "2024-03-15",
]

FIELDS = [
    "order_id", "order_date", "customer_id", "customer_name",
    "customer_email", "customer_age", "customer_gender", "customer_city",
    "customer_pincode", "product_id", "product_name", "category",
    "brand", "quantity", "unit_price", "discount_pct", "tax_pct",
    "final_amount", "status", "payment_method", "sales_channel",
    "delivery_days", "return_reason", "rating", "is_first_order",
    "promo_code_used", "warehouse_id"
]

os.makedirs(OUTPUT_DIR, exist_ok=True)

def dirty_str(val, null_prob=0.05):
    return None if random.random() < null_prob else val

def dirty_num(val, null_prob=0.05, corrupt_prob=0.02):
    if random.random() < null_prob:
        return None
    if random.random() < corrupt_prob:
        return random.choice([-1, 99999, 0])
    return val

print("=" * 60)
print("  GENERATING 1M DIRTY E-COMMERCE RECORDS")
print("=" * 60)

with open(ORDERS_FILE, "w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(f, fieldnames=FIELDS)
    writer.writeheader()
    batch = []

    for i in range(1, TOTAL_ROWS + 1):
        date_str     = random.choice(DATES)
        quantity     = random.randint(1, 10)
        unit_price   = round(random.uniform(50, 50000), 2)
        discount_pct = random.choice([0, 5, 10, 15, 20, 25, 30])
        tax_pct      = random.choice([0, 5, 12, 18, 28])
        final_amount = round(unit_price * quantity * (1 - discount_pct / 100) * (1 + tax_pct / 100), 2)
        status       = random.choices(STATUSES, weights=[15,3,2,8,2,4,4,1,3,1], k=1)[0]
        delivery_days = random.randint(1, 14) if status not in ["CANCELLED", "cancelled", None] else 0

        batch.append({
            "order_id":         f"ORD{i:08d}" if random.random() > 0.01 else None,
            "order_date":       dirty_str(date_str, 0.02),
            "customer_id":      f"CUST{random.randint(1, 50000):06d}",
            "customer_name":    dirty_str(fake.name(), 0.03),
            "customer_email":   dirty_str(fake.email(), 0.05),
            "customer_age":     dirty_num(random.randint(18, 70), 0.04, 0.02),
            "customer_gender":  random.choice(GENDERS),
            "customer_city":    dirty_str(random.choice(CITIES), 0.03),
            "customer_pincode": dirty_str(fake.postcode(), 0.06),
            "product_id":       f"PROD{random.randint(1, 500):04d}",
            "product_name":     dirty_str(fake.catch_phrase()[:50], 0.02),
            "category":         dirty_str(random.choice(CATEGORIES), 0.03),
            "brand":            dirty_str(fake.company()[:30], 0.04),
            "quantity":         dirty_num(quantity, 0.02, 0.01),
            "unit_price":       dirty_num(unit_price, 0.02, 0.01),
            "discount_pct":     dirty_num(discount_pct, 0.03),
            "tax_pct":          dirty_num(tax_pct, 0.03),
            "final_amount":     dirty_num(final_amount, 0.02, 0.01),
            "status":           status,
            "payment_method":   random.choice(PAYMENTS),
            "sales_channel":    random.choice(CHANNELS),
            "delivery_days":    dirty_num(delivery_days, 0.03),
            "return_reason":    random.choice(RETURN_REASONS) if status == "RETURNED" else None,
            "rating":           dirty_num(round(random.uniform(1, 5), 1), 0.08),
            "is_first_order":   random.choice([True, False, None]),
            "promo_code_used":  random.choice([True, False, None]),
            "warehouse_id":     dirty_str(f"WH{random.randint(1, 20):02d}", 0.04),
        })

        if i % 100_000 == 0:
            writer.writerows(batch)
            batch = []
            print(f"  ✅ {i:,} rows written...")

    if batch:
        writer.writerows(batch)

print(f"\n  DONE! {TOTAL_ROWS:,} dirty rows → {ORDERS_FILE}")
print(f"\n  Mess includes:")
print(f"  • Nulls across all columns (2-8% per column)")
print(f"  • Inconsistent casing: DELIVERED / delivered / Delivered")
print(f"  • Corrupt numbers: -1, 99999, 0 in price/age/quantity")
print(f"  • Mixed gender formats: Male / M / MALE")
print(f"  • 10 dates across Jan-Mar 2024")
print(f"\n  Next: python spark_clean.py")
