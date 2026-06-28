"""
clv_analysis.py — Integration Query (Part 3): Customer Lifetime Value (CLV) Estimation.

Business question:
    "Which users represent the highest long-term value, and how does their
    on-site engagement (session frequency/duration from HBase) relate to
    their actual spend (from MongoDB)?"

Data sources combined:
    - MongoDB `users` (profile, registration_date)
    - MongoDB `transactions` (purchase history -> realized spend)
    - HBase `user_sessions` (engagement: session count, total/avg duration)

Processing:
    1. Pull user + transaction aggregates from MongoDB (pymongo aggregation).
    2. Pull engagement metrics per user from HBase (happybase scan).
    3. Join the two result sets in Python/pandas (small enough post-aggregation
       to not need Spark; for a larger-scale version this join would be done
       in Spark after loading both extracts as DataFrames).
    4. Compute a simple CLV estimate:
           CLV = avg_order_value * purchase_frequency_per_month * estimated_lifetime_months
       using a fixed estimated_lifetime_months as a simplifying assumption
       (documented as a limitation in the report).

Run:
    python clv_analysis.py
"""
import json
from collections import defaultdict
from datetime import datetime

import happybase
import pandas as pd
from pymongo import MongoClient

MONGO_URI = "mongodb://localhost:27017"
DB_NAME = "ecommerce"
HBASE_HOST = "localhost"
HBASE_PORT = 9090

ESTIMATED_LIFETIME_MONTHS = 24  # simplifying assumption — document as a limitation


def get_mongo_purchase_data():
    client = MongoClient(MONGO_URI)
    db = client[DB_NAME]

    pipeline = [
        {"$group": {
            "_id": "$user_id",
            "order_count": {"$sum": 1},
            "total_spent": {"$sum": "$total"},
            "first_order": {"$min": "$timestamp"},
            "last_order": {"$max": "$timestamp"},
        }}
    ]
    rows = list(db.transactions.aggregate(pipeline))

    users_by_id = {u["user_id"]: u for u in db.users.find({}, {"_id": 0})}

    records = []
    for r in rows:
        user_id = r["_id"]
        user = users_by_id.get(user_id, {})
        records.append({
            "user_id": user_id,
            "order_count": r["order_count"],
            "total_spent": round(r["total_spent"], 2),
            "registration_date": user.get("registration_date"),
            "country": user.get("geo_data", {}).get("country"),
        })
    return pd.DataFrame(records)


def get_hbase_engagement_data(user_ids):
    """
    Scans HBase user_sessions for each user_id prefix and aggregates
    session_count / total_duration / avg_duration. For a production system
    at scale, this would instead be a single distributed Spark job reading
    an HBase snapshot rather than per-user scans.
    """
    conn = happybase.Connection(HBASE_HOST, port=HBASE_PORT)
    table = conn.table("user_sessions")

    engagement = []
    for user_id in user_ids:
        prefix = f"{user_id}_".encode()
        durations = []
        conversions = 0
        for _, data in table.scan(row_prefix=prefix):
            durations.append(int(data.get(b"meta:duration_seconds", b"0")))
            if data.get(b"meta:conversion_status", b"").decode() == "converted":
                conversions += 1
        engagement.append({
            "user_id": user_id,
            "session_count": len(durations),
            "total_duration_seconds": sum(durations),
            "avg_duration_seconds": round(sum(durations) / len(durations), 1) if durations else 0,
            "converted_sessions": conversions,
        })
    return pd.DataFrame(engagement)


def compute_clv(df):
    df["months_active"] = df["registration_date"].apply(
        lambda d: max(1, (datetime.now() - datetime.fromisoformat(d)).days / 30) if d else 1
    )
    df["purchase_frequency_per_month"] = df["order_count"] / df["months_active"]
    df["avg_order_value"] = df["total_spent"] / df["order_count"].replace(0, 1)
    df["estimated_clv"] = (
        df["avg_order_value"] * df["purchase_frequency_per_month"] * ESTIMATED_LIFETIME_MONTHS
    ).round(2)
    return df


def main():
    print("Pulling purchase data from MongoDB...")
    mongo_df = get_mongo_purchase_data()
    print(f"  {len(mongo_df)} users with at least one transaction")

    print("Pulling engagement data from HBase for those users...")
    hbase_df = get_hbase_engagement_data(mongo_df["user_id"].tolist())

    print("Joining MongoDB + HBase extracts...")
    merged = mongo_df.merge(hbase_df, on="user_id", how="left").fillna(0)

    print("Computing CLV estimates...")
    result = compute_clv(merged)

    result = result.sort_values("estimated_clv", ascending=False)
    print("\n=== Top 20 users by estimated CLV ===")
    print(result[[
        "user_id", "country", "order_count", "total_spent",
        "session_count", "avg_duration_seconds", "estimated_clv"
    ]].head(20).to_string(index=False))

    out_path = "clv_results.csv"
    result.to_csv(out_path, index=False)
    print(f"\nSaved full results to {out_path}")


if __name__ == "__main__":
    main()
