"""
generate_charts.py — Visualization & Insights (Part 4).

Produces 4 static charts:
  1. Sales/revenue over time (by month)
  2. Customer segmentation: spend distribution by bucket
  3. Top-selling vs most-viewed products
  4. Conversion funnel stages

Pulls data straight from MongoDB (and HBase-derived CSV if available) so this
can be re-run anytime after the loaders have been run.

Run:
    python generate_charts.py
"""
import os
import json
from collections import defaultdict

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
from pymongo import MongoClient

MONGO_URI = "mongodb://localhost:27017"
DB_NAME = "ecommerce"
OUT_DIR = os.path.join(os.path.dirname(__file__), "output")
DATA_DIR = os.path.join(os.path.dirname(__file__), "..", "data")

os.makedirs(OUT_DIR, exist_ok=True)


def chart_revenue_over_time(db):
    pipeline = [
        {"$group": {
            "_id": {"$substrCP": ["$timestamp", 0, 7]},  # YYYY-MM
            "revenue": {"$sum": "$total"},
            "orders": {"$sum": 1}
        }},
        {"$sort": {"_id": 1}}
    ]
    rows = list(db.transactions.aggregate(pipeline))
    df = pd.DataFrame(rows).rename(columns={"_id": "month"})

    fig, ax1 = plt.subplots(figsize=(10, 5))
    ax1.bar(df["month"], df["revenue"], color="#4C72B0", label="Revenue")
    ax1.set_ylabel("Revenue ($)")
    ax1.set_xlabel("Month")
    ax1.set_title("Monthly Revenue Trend")
    plt.xticks(rotation=45)
    fig.tight_layout()
    fig.savefig(os.path.join(OUT_DIR, "1_revenue_over_time.png"), dpi=150)
    plt.close(fig)
    print("Saved 1_revenue_over_time.png")


def chart_customer_segmentation(db):
    pipeline = [
        {"$bucket": {
            "groupBy": "$purchase_summary.total_spent",
            "boundaries": [0, 20000, 35000, 50000, 65000, 1000000],
            "default": "65000+",
            "output": {
                "user_count": {"$sum": 1},
                "avg_spent": {"$avg": "$purchase_summary.total_spent"}
            }
        }}
    ]
    rows = list(db.users.aggregate(pipeline))
    labels = [str(r["_id"]) for r in rows]
    counts = [r["user_count"] for r in rows]
    avg_spent = [round(r["avg_spent"], 2) for r in rows]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 5))
    ax1.bar(labels, counts, color="#55A868")
    ax1.set_title("User Count by Spend Bucket")
    ax1.set_xlabel("Spend bucket lower bound ($)")
    ax1.set_ylabel("Number of users")

    ax2.bar(labels, avg_spent, color="#C44E52")
    ax2.set_title("Average Spend within Bucket")
    ax2.set_xlabel("Spend bucket lower bound ($)")
    ax2.set_ylabel("Avg total spent ($)")

    fig.tight_layout()
    fig.savefig(os.path.join(OUT_DIR, "2_customer_segmentation.png"), dpi=150)
    plt.close(fig)
    print("Saved 2_customer_segmentation.png")


def chart_top_selling_vs_viewed(db):
    sold_pipeline = [
        {"$unwind": "$items"},
        {"$group": {"_id": "$items.product_id", "qty_sold": {"$sum": "$items.quantity"}}},
        {"$sort": {"qty_sold": -1}},
        {"$limit": 10}
    ]
    sold = {r["_id"]: r["qty_sold"] for r in db.transactions.aggregate(sold_pipeline)}

    # Most-viewed: derive from session files directly (lighter than loading all into Mongo)
    view_counts = defaultdict(int)
    import glob
    for f in glob.glob(os.path.join(DATA_DIR, "sessions_*.json")):
        with open(f) as fh:
            for session in json.load(fh):
                for pid in session.get("viewed_products", []):
                    view_counts[pid] += 1
    most_viewed = dict(sorted(view_counts.items(), key=lambda x: -x[1])[:10])

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13, 5))
    ax1.barh(list(sold.keys())[::-1], list(sold.values())[::-1], color="#4C72B0")
    ax1.set_title("Top 10 Selling Products (qty sold)")

    ax2.barh(list(most_viewed.keys())[::-1], list(most_viewed.values())[::-1], color="#DD8452")
    ax2.set_title("Top 10 Most-Viewed Products")

    fig.tight_layout()
    fig.savefig(os.path.join(OUT_DIR, "3_top_selling_vs_viewed.png"), dpi=150)
    plt.close(fig)
    print("Saved 3_top_selling_vs_viewed.png")


def chart_conversion_funnel():
    """Computed from raw session JSON: how many distinct sessions reach each
    funnel stage (home -> category/search -> product_detail -> cart -> checkout -> confirmation)."""
    import glob
    stage_order = ["home", "search", "category_listing", "product_detail", "cart", "checkout", "confirmation"]
    sessions_reaching = defaultdict(set)

    for f in glob.glob(os.path.join(DATA_DIR, "sessions_*.json")):
        with open(f) as fh:
            for session in json.load(fh):
                stages_seen = {pv["page_type"] for pv in session.get("page_views", [])}
                for stage in stages_seen:
                    sessions_reaching[stage].add(session["session_id"])

    counts = [len(sessions_reaching.get(stage, set())) for stage in stage_order]

    fig, ax = plt.subplots(figsize=(9, 5))
    ax.bar(stage_order, counts, color="#8172B2")
    ax.set_title("Conversion Funnel — Sessions Reaching Each Stage")
    ax.set_ylabel("Number of sessions")
    plt.xticks(rotation=30)
    fig.tight_layout()
    fig.savefig(os.path.join(OUT_DIR, "4_conversion_funnel.png"), dpi=150)
    plt.close(fig)
    print("Saved 4_conversion_funnel.png")


def main():
    client = MongoClient(MONGO_URI)
    db = client[DB_NAME]

    chart_revenue_over_time(db)
    chart_customer_segmentation(db)
    chart_top_selling_vs_viewed(db)
    chart_conversion_funnel()

    print(f"\nAll charts saved to {OUT_DIR}/")


if __name__ == "__main__":
    main()