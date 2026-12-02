import os
import csv
import json
import random
from datetime import datetime, timedelta
from src.config import LANDING_DIR


def generate_all_sample_data():
    os.makedirs(LANDING_DIR, exist_ok=True)
    random.seed(42)

    # 1. Generate customers.json (20 customers)
    cities = ["Mumbai", "Hyderabad", "Bengaluru", "Pune", "Chennai"]
    risk_tiers = ["LOW", "LOW", "MEDIUM", "HIGH"]
    customers = []
    for i in range(1, 21):
        customers.append({
            "customer_id": f"CUST_{i:03d}",
            "name": f"Customer_{i}",
            "risk_tier": random.choice(risk_tiers),
            "city": random.choice(cities)
        })

    cust_file = os.path.join(LANDING_DIR, "customers.json")
    with open(cust_file, "w", encoding="utf-8") as f:
        for c in customers:
            f.write(json.dumps(c) + "\n")

    # 2. Generate day1_transactions.csv (100 valid + 5 duplicates + 4 corrupt rows)
    headers = [
        "txn_id", "account_id", "customer_id", "amount",
        "txn_type", "merchant_category", "status", "updated_at"
    ]
    categories = ["RETAIL", "TRAVEL", "UTILITIES", "ELECTRONICS", "TRANSFER"]
    day1_rows = []
    base_time = datetime(2026, 12, 1, 9, 0, 0)

    for i in range(1, 101):
        cust_num = random.randint(1, 20)
        ts = base_time + timedelta(minutes=i * 3)
        day1_rows.append([
            f"TXN_{i:05d}",
            f"ACC_{cust_num:03d}",
            f"CUST_{cust_num:03d}",
            round(random.uniform(500.0, 25000.0), 2),
            random.choice(["DEBIT", "CREDIT"]),
            random.choice(categories),
            "PENDING",
            ts.strftime("%Y-%m-%d %H:%M:%S")
        ])

    # Add 3 rapid high-value transactions for ACC_005 to trigger fraud alert
    fraud_time = datetime(2026, 12, 1, 14, 0, 0)
    for j in range(1, 4):
        day1_rows.append([
            f"TXN_9000{j}", "ACC_005", "CUST_005", 55000.00,
            "DEBIT", "ELECTRONICS", "COMPLETED",
            (fraud_time + timedelta(minutes=j * 2)).strftime("%Y-%m-%d %H:%M:%S")
        ])

    # Add 5 exact duplicates
    day1_rows.extend(day1_rows[:5])

    # Add 4 bad/corrupt rows (missing txn_id, negative amount, bad amount string)
    day1_rows.append(["", "ACC_001", "CUST_001", 1200.0, "DEBIT", "RETAIL", "COMPLETED", "2026-12-01 10:00:00"])
    day1_rows.append(["TXN_BAD_1", "ACC_002", "CUST_002", -500.0, "DEBIT", "RETAIL", "COMPLETED", "2026-12-01 10:05:00"])
    day1_rows.append(["TXN_BAD_2", "ACC_003", "CUST_003", "INVALID_AMT", "DEBIT", "RETAIL", "COMPLETED", "2026-12-01 10:10:00"])
    day1_rows.append(["TXN_BAD_3", None, "CUST_004", 900.0, "CREDIT", "TRAVEL", "COMPLETED", "2026-12-01 10:15:00"])

    day1_file = os.path.join(LANDING_DIR, "day1_transactions.csv")
    with open(day1_file, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(headers)
        writer.writerows(day1_rows)

    # 3. Generate day2_transactions.csv (30 new rows + 15 CDC status updates from Day 1)
    day2_rows = []
    day2_time = datetime(2026, 12, 2, 9, 0, 0)

    # 15 updates to Day 1 transactions (PENDING -> COMPLETED)
    for i in range(1, 16):
        orig = day1_rows[i - 1]
        day2_rows.append([
            orig[0], orig[1], orig[2], orig[3],
            orig[4], orig[5], "COMPLETED",
            (day2_time + timedelta(minutes=i)).strftime("%Y-%m-%d %H:%M:%S")
        ])

    # 30 brand-new Day 2 transactions
    for i in range(101, 131):
        cust_num = random.randint(1, 20)
        ts = day2_time + timedelta(minutes=i * 2)
        day2_rows.append([
            f"TXN_{i:05d}",
            f"ACC_{cust_num:03d}",
            f"CUST_{cust_num:03d}",
            round(random.uniform(300.0, 18000.0), 2),
            random.choice(["DEBIT", "CREDIT"]),
            random.choice(categories),
            "COMPLETED",
            ts.strftime("%Y-%m-%d %H:%M:%S")
        ])

    day2_file = os.path.join(LANDING_DIR, "day2_transactions.csv")
    with open(day2_file, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(headers)
        writer.writerows(day2_rows)

    print(f"[DATA GEN] Created sample files in {LANDING_DIR}")


if __name__ == "__main__":
    generate_all_sample_data()
