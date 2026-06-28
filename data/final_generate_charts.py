"""
generate_charts.py — Visualization & Insights (Part 4).

Produces 6 static charts:
  1. Monthly revenue trend (bars) + order count (line, dual axis)
  2. Customer segmentation: user count and revenue share by spend bucket
  3. Top-selling vs most-viewed products, with value labels
  4. Conversion funnel with stage-to-stage drop-off percentages
  5. Cohort analysis heatmap: avg order value by registration cohort x month
     (reads spark/output/cohort_analysis.csv, produced by batch_processing.py)
  6. CLV distribution + top 20 users by estimated CLV
     (reads integration/clv_results.csv, produced by clv_analysis.py)

Pulls data from MongoDB plus the CSV outputs already produced by the Spark
and integration steps, so re-run this anytime after those have completed.

Run:
    python generate_charts.py
"""
import os
import json
from collections import defaultdict

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import pandas as pd
from pymongo import MongoClient

MONGO_URI = "mongodb://localhost:27017"
DB_NAME = "ecommerce"
OUT_DIR = os.path.join(os.path.dirname(__file__), "output")
DATA_DIR = os.path.join(os.path.dirname(__file__), "..", "data")
COHORT_CSV = os.path.join(os.path.dirname(__file__), "..", "spark", "output", "cohort_analysis.csv")
CLV_CSV = os.path.join(os.path.dirname(__file__), "..", "integration", "clv_results.csv")

os.makedirs(OUT_DIR, exist_ok=True)


def _fmt_dollars(x, _pos=None):
    if x >= 1_000_000:
        return f"${x/1_000_000:.1f}M"
    if x >= 1_000:
        return f"${x/1_000:.0f}K"
    return f"${x:.0f}"


def _add_bar_labels(ax, bars, fmt=lambda v: f"{v:,.0f}"):
    for bar in bars:
        height = bar.get_height()
        ax.annotate(
            fmt(height),
            xy=(bar.get_x() + bar.get_width() / 2, height),
            xytext=(0, 4),
            textcoords="offset points",
            ha="center", va="bottom", fontsize=8,
        )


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

    fig, ax1 = plt.subplots(figsize=(11, 5.5))
    bars = ax1.bar(df["month"], df["revenue"], color="#4C72B0", label="Revenue", width=0.6)
    ax1.set_ylabel("Revenue ($)", color="#4C72B0")
    ax1.set_xlabel("Month")
    ax1.set_title("Monthly Revenue Trend & Order Volume")
    ax1.yaxis.set_major_formatter(mticker.FuncFormatter(_fmt_dollars))
    ax1.tick_params(axis="y", labelcolor="#4C72B0")
    _add_bar_labels(ax1, bars, fmt=_fmt_dollars)

    ax2 = ax1.twinx()
    ax2.plot(df["month"], df["orders"], color="#C44E52", marker="o", linewidth=2.5, label="Orders")
    ax2.set_ylabel("Number of orders", color="#C44E52")
    ax2.tick_params(axis="y", labelcolor="#C44E52")
    for x, y in zip(df["month"], df["orders"]):
        ax2.annotate(f"{y:,.0f}", (x, y), textcoords="offset points", xytext=(0, 10),
                     ha="center", fontsize=8, color="#C44E52")

    plt.xticks(rotation=30)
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
                "avg_spent": {"$avg": "$purchase_summary.total_spent"},
                "total_revenue": {"$sum": "$purchase_summary.total_spent"},
            }
        }}
    ]
    rows = list(db.users.aggregate(pipeline))

    label_map = {0: "$0-20K", 20000: "$20-35K", 35000: "$35-50K", 50000: "$50-65K"}
    labels = [label_map.get(r["_id"], str(r["_id"])) for r in rows]
    counts = [r["user_count"] for r in rows]
    avg_spent = [round(r["avg_spent"], 2) for r in rows]
    total_rev = [r["total_revenue"] for r in rows]
    total_users = sum(counts)
    total_all_revenue = sum(total_rev)

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13, 5.5))

    bars1 = ax1.bar(labels, counts, color="#55A868")
    ax1.set_title("User Count by Spend Bucket")
    ax1.set_xlabel("Total spend bucket")
    ax1.set_ylabel("Number of users")
    _add_bar_labels(ax1, bars1)
    for bar, c in zip(bars1, counts):
        pct = 100 * c / total_users if total_users else 0
        ax1.annotate(f"{pct:.1f}%", (bar.get_x() + bar.get_width() / 2, bar.get_height() / 2),
                     ha="center", va="center", fontsize=9, color="white", fontweight="bold")

    bars2 = ax2.bar(labels, total_rev, color="#C44E52")
    ax2.set_title("Revenue Contribution by Spend Bucket")
    ax2.set_xlabel("Total spend bucket")
    ax2.set_ylabel("Total revenue ($)")
    ax2.yaxis.set_major_formatter(mticker.FuncFormatter(_fmt_dollars))
    for bar, r in zip(bars2, total_rev):
        pct = 100 * r / total_all_revenue if total_all_revenue else 0
        ax2.annotate(f"{pct:.1f}% of revenue", (bar.get_x() + bar.get_width() / 2, bar.get_height()),
                     xytext=(0, 4), textcoords="offset points", ha="center", fontsize=8)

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

    view_counts = defaultdict(int)
    import glob
    for f in glob.glob(os.path.join(DATA_DIR, "sessions_*.json")):
        with open(f) as fh:
            for session in json.load(fh):
                for pid in session.get("viewed_products", []):
                    view_counts[pid] += 1
    most_viewed = dict(sorted(view_counts.items(), key=lambda x: -x[1])[:10])

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14, 5.5))

    keys1, vals1 = list(sold.keys())[::-1], list(sold.values())[::-1]
    bars1 = ax1.barh(keys1, vals1, color="#4C72B0")
    ax1.set_title("Top 10 Selling Products (qty sold)")
    ax1.set_xlabel("Units sold")
    for bar, v in zip(bars1, vals1):
        ax1.annotate(f"{v:,}", (bar.get_width(), bar.get_y() + bar.get_height() / 2),
                     xytext=(4, 0), textcoords="offset points", va="center", fontsize=8)

    keys2, vals2 = list(most_viewed.keys())[::-1], list(most_viewed.values())[::-1]
    bars2 = ax2.barh(keys2, vals2, color="#DD8452")
    ax2.set_title("Top 10 Most-Viewed Products")
    ax2.set_xlabel("Number of views")
    for bar, v in zip(bars2, vals2):
        ax2.annotate(f"{v:,}", (bar.get_width(), bar.get_y() + bar.get_height() / 2),
                     xytext=(4, 0), textcoords="offset points", va="center", fontsize=8)

    # Highlight any product appearing in both lists (sales AND views)
    overlap = set(sold.keys()) & set(most_viewed.keys())
    if overlap:
        fig.suptitle(f"Products appearing in both lists: {', '.join(sorted(overlap))}", fontsize=9, y=1.02)
    else:
        fig.suptitle("No overlap between top-sold and top-viewed products — a possible "
                      "pricing/conversion opportunity (see report insights)", fontsize=9, y=1.02)

    fig.tight_layout()
    fig.savefig(os.path.join(OUT_DIR, "3_top_selling_vs_viewed.png"), dpi=150, bbox_inches="tight")
    plt.close(fig)
    print("Saved 3_top_selling_vs_viewed.png")


def chart_conversion_funnel():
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
    max_count = max(counts) if counts else 1

    fig, ax = plt.subplots(figsize=(10, 5.5))
    bars = ax.bar(stage_order, counts, color="#8172B2")
    ax.set_title("Conversion Funnel — Sessions Reaching Each Stage")
    ax.set_ylabel("Number of sessions")
    ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"{x/1e6:.2f}M" if x >= 1e6 else f"{x/1e3:.0f}K"))

    for i, (bar, c) in enumerate(zip(bars, counts)):
        ax.annotate(f"{c:,}", (bar.get_x() + bar.get_width() / 2, c),
                    xytext=(0, 4), textcoords="offset points", ha="center", fontsize=8, fontweight="bold")
        if i > 0 and counts[i - 1] > 0:
            drop_pct = 100 * (counts[i - 1] - c) / counts[i - 1]
            ax.annotate(f"{drop_pct:+.0f}%" if drop_pct < 0 else f"-{drop_pct:.0f}%",
                        (bar.get_x() + bar.get_width() / 2, c / 2),
                        ha="center", fontsize=8, color="white", fontweight="bold")

    overall_rate = 100 * counts[-1] / max_count if max_count else 0
    ax.text(0.99, 0.95, f"Overall reach->confirmation rate: {overall_rate:.1f}%",
            transform=ax.transAxes, ha="right", va="top", fontsize=9,
            bbox=dict(boxstyle="round", facecolor="white", alpha=0.8))

    plt.xticks(rotation=30)
    fig.tight_layout()
    fig.savefig(os.path.join(OUT_DIR, "4_conversion_funnel.png"), dpi=150)
    plt.close(fig)
    print("Saved 4_conversion_funnel.png")


def chart_cohort_heatmap():
    if not os.path.exists(COHORT_CSV):
        print(f"Skipping cohort heatmap — {COHORT_CSV} not found. "
              f"Run spark/batch_processing.py first to generate it.")
        return

    df = pd.read_csv(COHORT_CSV)
    pivot = df.pivot(index="cohort_month", columns="txn_month", values="avg_order_value")
    pivot = pivot.sort_index().sort_index(axis=1)

    fig, ax = plt.subplots(figsize=(10, 6))
    im = ax.imshow(pivot.values, cmap="YlGnBu", aspect="auto")
    ax.set_xticks(range(len(pivot.columns)))
    ax.set_xticklabels(pivot.columns, rotation=30)
    ax.set_yticks(range(len(pivot.index)))
    ax.set_yticklabels(pivot.index)
    ax.set_xlabel("Transaction month")
    ax.set_ylabel("Registration cohort month")
    ax.set_title("Cohort Analysis — Avg Order Value ($) by Registration Cohort x Month")

    for i in range(pivot.shape[0]):
        for j in range(pivot.shape[1]):
            val = pivot.values[i, j]
            if not pd.isna(val):
                ax.text(j, i, f"{val:.0f}", ha="center", va="center", fontsize=8,
                        color="black" if val < pivot.values[~pd.isna(pivot.values)].mean() * 1.3 else "white")

    fig.colorbar(im, ax=ax, label="Avg order value ($)")
    fig.tight_layout()
    fig.savefig(os.path.join(OUT_DIR, "5_cohort_heatmap.png"), dpi=150)
    plt.close(fig)
    print("Saved 5_cohort_heatmap.png")


def chart_clv_distribution():
    if not os.path.exists(CLV_CSV):
        print(f"Skipping CLV chart — {CLV_CSV} not found. "
              f"Run integration/clv_analysis.py first to generate it.")
        return

    df = pd.read_csv(CLV_CSV)

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14, 5.5))

    ax1.hist(df["estimated_clv"], bins=40, color="#4C72B0", edgecolor="white")
    ax1.set_title("Distribution of Estimated CLV Across All Users")
    ax1.set_xlabel("Estimated CLV ($)")
    ax1.set_ylabel("Number of users")
    ax1.xaxis.set_major_formatter(mticker.FuncFormatter(_fmt_dollars))
    mean_clv = df["estimated_clv"].mean()
    ax1.axvline(mean_clv, color="#C44E52", linestyle="--", linewidth=2)
    ax1.annotate(f"Mean: {_fmt_dollars(mean_clv)}", (mean_clv, ax1.get_ylim()[1] * 0.9),
                 xytext=(8, 0), textcoords="offset points", color="#C44E52", fontweight="bold")

    top20 = df.sort_values("estimated_clv", ascending=False).head(20)
    bars = ax2.barh(top20["user_id"][::-1], top20["estimated_clv"][::-1], color="#55A868")
    ax2.set_title("Top 20 Users by Estimated CLV")
    ax2.set_xlabel("Estimated CLV ($)")
    ax2.xaxis.set_major_formatter(mticker.FuncFormatter(_fmt_dollars))
    for bar, v in zip(bars, top20["estimated_clv"][::-1]):
        ax2.annotate(_fmt_dollars(v), (bar.get_width(), bar.get_y() + bar.get_height() / 2),
                     xytext=(4, 0), textcoords="offset points", va="center", fontsize=7)

    fig.tight_layout()
    fig.savefig(os.path.join(OUT_DIR, "6_clv_distribution.png"), dpi=150)
    plt.close(fig)
    print("Saved 6_clv_distribution.png")


def main():
    client = MongoClient(MONGO_URI)
    db = client[DB_NAME]

    chart_revenue_over_time(db)
    chart_customer_segmentation(db)
    chart_top_selling_vs_viewed(db)
    chart_conversion_funnel()
    chart_cohort_heatmap()
    chart_clv_distribution()

    print(f"\nAll charts saved to {OUT_DIR}/")


if __name__ == "__main__":
    main()