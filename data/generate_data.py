"""
Data Generator — Simulates fetching orders data from an API.
Intentionally injects data quality issues so our DQ framework catches them.
This mirrors real-world ETL: you never get clean data from APIs.
"""

import pandas as pd
import numpy as np
from faker import Faker
import random
import json
from datetime import datetime, timedelta

fake = Faker()
random.seed(42)
np.random.seed(42)


def generate_orders(n_records=1000, inject_issues=True):
    """
    Generates a realistic orders dataset.
    
    inject_issues=True simulates what real API data looks like:
    - Some nulls where there shouldn't be any
    - Some negative prices (bad data from source)
    - Some future dates (pipeline bug)
    - Duplicate order IDs (API pagination overlap)
    - Invalid status codes (source system inconsistency)
    """

    valid_statuses = ["pending", "processing", "shipped", "delivered", "cancelled"]
    
    records = []
    for i in range(n_records):
        order_date = fake.date_time_between(start_date="-1y", end_date="now")
        records.append({
            "order_id":        f"ORD-{10000 + i}",
            "customer_id":     f"CUST-{random.randint(1000, 9999)}",
            "customer_email":  fake.email(),
            "product_id":      f"PROD-{random.randint(100, 999)}",
            "product_name":    fake.word().capitalize() + " " + random.choice(["Pro", "Plus", "Basic", "Premium"]),
            "quantity":        random.randint(1, 20),
            "unit_price":      round(random.uniform(5.0, 500.0), 2),
            "total_amount":    None,  # will calculate below
            "order_date":      order_date.strftime("%Y-%m-%d %H:%M:%S"),
            "status":          random.choice(valid_statuses),
            "country":         fake.country_code(),
            "region":          random.choice(["EMEA", "AMER", "APAC"]),
        })
    
    df = pd.DataFrame(records)
    df["total_amount"] = (df["quantity"] * df["unit_price"]).round(2)

    # ── Inject data quality issues ──────────────────────────────────────────
    if inject_issues:
        print("[DATA GEN] Injecting realistic data quality issues...")

        # 1. Null customer emails (2% of records)
        null_email_idx = df.sample(frac=0.02).index
        df.loc[null_email_idx, "customer_email"] = None

        # 2. Negative unit prices — bad data from source system (1%)
        neg_price_idx = df.sample(frac=0.01).index
        df.loc[neg_price_idx, "unit_price"] = df.loc[neg_price_idx, "unit_price"] * -1

        # 3. Future order dates — pipeline bug injecting wrong timestamps (0.5%)
        future_idx = df.sample(frac=0.005).index
        future_date = (datetime.now() + timedelta(days=30)).strftime("%Y-%m-%d %H:%M:%S")
        df.loc[future_idx, "order_date"] = future_date

        # 4. Duplicate order IDs — API pagination overlap (5 duplicates)
        dup_rows = df.sample(5).copy()
        df = pd.concat([df, dup_rows], ignore_index=True)

        # 5. Invalid status values — source system inconsistency (0.5%)
        bad_status_idx = df.sample(frac=0.005).index
        df.loc[bad_status_idx, "status"] = random.choice(["UNKNOWN", "error", "NULL", "refunded"])

        # 6. Zero quantity orders (0.3%)
        zero_qty_idx = df.sample(frac=0.003).index
        df.loc[zero_qty_idx, "quantity"] = 0

        print(f"  ✓ Null emails injected:       {len(null_email_idx)}")
        print(f"  ✓ Negative prices injected:   {len(neg_price_idx)}")
        print(f"  ✓ Future dates injected:       {len(future_idx)}")
        print(f"  ✓ Duplicate order IDs:         5")
        print(f"  ✓ Invalid statuses:            ~{int(len(df)*0.005)}")
        print(f"  ✓ Zero quantity orders:        ~{int(len(df)*0.003)}")

    return df


if __name__ == "__main__":
    df = generate_orders(n_records=1000, inject_issues=True)
    
    output_path = "/home/claude/dq_framework/data/orders_raw.csv"
    df.to_csv(output_path, index=False)
    
    print(f"\n[DATA GEN] Dataset saved → {output_path}")
    print(f"[DATA GEN] Shape: {df.shape[0]} rows × {df.shape[1]} columns")
    print(f"\nSample:\n{df.head(3).to_string()}")

    # Also save a metadata file — good practice, always know your source
    meta = {
        "generated_at":  datetime.now().isoformat(),
        "source":        "simulated API (orders service)",
        "total_records": len(df),
        "columns":       list(df.columns),
        "issues_injected": True
    }
    with open("/home/claude/dq_framework/data/orders_meta.json", "w") as f:
        json.dump(meta, f, indent=2)
    print("\n[DATA GEN] Metadata saved → data/orders_meta.json")