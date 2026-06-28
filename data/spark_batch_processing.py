"""
batch_processing.py — Spark batch jobs (Part 2):
  1. Clean/normalize raw JSON data.
  2. "Products frequently viewed together" (co-occurrence in sessions).
  3. Cohort analysis: group users by registration month, track spend over
     subsequent months.

Run:
    python batch_processing.py
"""
import os
import sys
from itertools import combinations

# Pin Spark's Python workers to this exact interpreter (fixes Windows
# "Cannot run program python3" errors).
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType

DATA_DIR = os.path.join(os.path.dirname(__file__), "..", "data")


def get_spark():
    return (
        SparkSession.builder
        .appName("EcommerceBatchProcessing")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.memory", "8g")
        .config("spark.executor.memory", "8g")
        .getOrCreate()
    )


def load_dataframes(spark):
    users = spark.read.option("multiLine", True).json(os.path.join(DATA_DIR, "users.json"))
    products = spark.read.option("multiLine", True).json(os.path.join(DATA_DIR, "products.json"))
    transactions = spark.read.option("multiLine", True).json(os.path.join(DATA_DIR, "transactions.json"))
    sessions = spark.read.option("multiLine", True).json(os.path.join(DATA_DIR, "sessions_*.json"))
    return users, products, transactions, sessions


def clean_data(users, products, transactions, sessions):
    """Basic cleaning/normalization: drop nulls in required fields, dedupe,
    standardize types and string casing."""
    users_clean = (
        users.dropDuplicates(["user_id"])
        .filter(F.col("user_id").isNotNull())
        .withColumn("country", F.upper(F.col("geo_data.country")))
    )

    products_clean = (
        products.dropDuplicates(["product_id"])
        .na.fill({"current_stock": 0, "is_active": False})
        .withColumn("base_price", F.col("base_price").cast("double"))
    )

    transactions_clean = (
        transactions.dropDuplicates(["transaction_id"])
        .na.drop(subset=["transaction_id", "user_id", "items"])
        .withColumn("total", F.col("total").cast("double"))
        .withColumn("timestamp", F.to_timestamp("timestamp"))
    )

    sessions_clean = (
        sessions.dropDuplicates(["session_id"])
        .na.drop(subset=["session_id", "user_id"])
        .withColumn("start_time", F.to_timestamp("start_time"))
    )

    return users_clean, products_clean, transactions_clean, sessions_clean


def products_viewed_together(sessions, top_n=20):
    """
    "Products frequently viewed together": for each session, look at the set
    of viewed_products, generate all unordered pairs, and count pair
    frequency across all sessions. This is a simplified market-basket /
    co-occurrence analysis appropriate for Spark's distributed processing.
    """
    viewed = sessions.select("session_id", "viewed_products").rdd

    def make_pairs(row):
        products = sorted(set(row.viewed_products or []))
        return [((a, b), 1) for a, b in combinations(products, 2)]

    pair_counts = (
        viewed.flatMap(make_pairs)
        .reduceByKey(lambda a, b: a + b)
        .sortBy(lambda x: -x[1])
        .take(top_n)
    )
    return pair_counts


def cohort_analysis(spark, users, transactions):
    """
    Cohort analysis: group users by registration month, then for each
    subsequent calendar month, compute total/average spend of that cohort.
    """
    users_m = users.withColumn(
        "cohort_month", F.date_format("registration_date", "yyyy-MM")
    ).select("user_id", "cohort_month")

    txns_m = transactions.withColumn(
        "txn_month", F.date_format("timestamp", "yyyy-MM")
    ).select("user_id", "txn_month", "total")

    joined = users_m.join(txns_m, on="user_id", how="inner")

    cohort_summary = (
        joined.groupBy("cohort_month", "txn_month")
        .agg(
            F.countDistinct("user_id").alias("active_users"),
            F.sum("total").alias("total_revenue"),
            F.avg("total").alias("avg_order_value"),
        )
        .orderBy("cohort_month", "txn_month")
    )
    return cohort_summary


def main():
    spark = get_spark()
    spark.sparkContext.setLogLevel("WARN")

    users, products, transactions, sessions = load_dataframes(spark)
    users, products, transactions, sessions = clean_data(users, products, transactions, sessions)

    print("\n=== Cleaned row counts ===")
    print("users:", users.count(), "products:", products.count(),
          "transactions:", transactions.count(), "sessions:", sessions.count())

    print("\n=== Top 20 product pairs frequently viewed together ===")
    for pair, count in products_viewed_together(sessions):
        print(pair, "->", count)

    print("\n=== Cohort analysis: revenue by registration cohort x transaction month ===")
    cohort_df = cohort_analysis(spark, users, transactions)
    cohort_df.show(50, truncate=False)

    # Persist outputs for the visualization step
    out_dir = os.path.join(os.path.dirname(__file__), "output")
    os.makedirs(out_dir, exist_ok=True)
    cohort_df.toPandas().to_csv(os.path.join(out_dir, "cohort_analysis.csv"), index=False)
    print(f"\nSaved cohort_analysis.csv to {out_dir}")

    spark.stop()


if __name__ == "__main__":
    main()