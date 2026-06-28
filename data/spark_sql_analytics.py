"""
spark_sql_analytics.py — Spark SQL queries (Part 2 requirement).

Demonstrates Spark SQL over DataFrames built from the raw JSON, including
joins that mirror what you'd otherwise do via MongoDB $lookup or app-level
joins between MongoDB and HBase data once loaded into Spark.

Run:
    python spark_sql_analytics.py
"""
import os
import sys

# Pin Spark's Python workers to this exact interpreter (fixes Windows
# "Cannot run program python3" errors).
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession

DATA_DIR = os.path.join(os.path.dirname(__file__), "..", "data")


def get_spark():
    return (
        SparkSession.builder
        .appName("EcommerceSparkSQL")
        .master("local[*]")
        .config("spark.driver.memory", "6g")
        .config("spark.executor.memory", "6g")
        .getOrCreate()
    )


def main():
    spark = get_spark()
    spark.sparkContext.setLogLevel("WARN")

    users = spark.read.option("multiLine", True).json(os.path.join(DATA_DIR, "users.json"))
    products = spark.read.option("multiLine", True).json(os.path.join(DATA_DIR, "products.json"))
    categories = spark.read.option("multiLine", True).json(os.path.join(DATA_DIR, "categories.json"))
    transactions = spark.read.option("multiLine", True).json(os.path.join(DATA_DIR, "transactions.json"))
    sessions = spark.read.option("multiLine", True).json(os.path.join(DATA_DIR, "sessions_*.json"))

    users.createOrReplaceTempView("users")
    products.createOrReplaceTempView("products")
    categories.createOrReplaceTempView("categories")
    transactions.createOrReplaceTempView("transactions")
    sessions.createOrReplaceTempView("sessions")

    # Line items need exploding before SQL can aggregate over them
    items = transactions.selectExpr(
        "transaction_id", "user_id", "timestamp", "explode(items) as item"
    )
    items.createOrReplaceTempView("transaction_items")

    print("\n=== Query 1: Revenue by category (joins transaction_items -> products -> categories) ===")
    spark.sql("""
        SELECT c.name AS category_name,
               ROUND(SUM(i.item.subtotal), 2) AS total_revenue,
               SUM(i.item.quantity) AS units_sold
        FROM transaction_items i
        JOIN products p ON i.item.product_id = p.product_id
        JOIN categories c ON p.category_id = c.category_id
        GROUP BY c.name
        ORDER BY total_revenue DESC
    """).show(25, truncate=False)

    print("\n=== Query 2: Monthly revenue trend ===")
    spark.sql("""
        SELECT date_format(timestamp, 'yyyy-MM') AS month,
               COUNT(DISTINCT transaction_id) AS num_orders,
               ROUND(SUM(total), 2) AS revenue
        FROM transactions
        GROUP BY month
        ORDER BY month
    """).show(50, truncate=False)

    print("\n=== Query 3: Conversion funnel stage counts (sessions by furthest page type reached) ===")
    spark.sql("""
        WITH exploded AS (
            SELECT session_id, conversion_status, explode(page_views) AS pv
            FROM sessions
        )
        SELECT pv.page_type AS funnel_stage, COUNT(DISTINCT session_id) AS sessions_reaching_stage
        FROM exploded
        GROUP BY pv.page_type
        ORDER BY sessions_reaching_stage DESC
    """).show(truncate=False)

    print("\n=== Query 4: Users with high engagement but no purchases (browsers-only) ===")
    spark.sql("""
        SELECT s.user_id,
               COUNT(DISTINCT s.session_id) AS num_sessions,
               SUM(s.duration_seconds) AS total_browse_seconds
        FROM sessions s
        LEFT JOIN transactions t ON s.user_id = t.user_id
        WHERE t.transaction_id IS NULL
        GROUP BY s.user_id
        ORDER BY total_browse_seconds DESC
        LIMIT 20
    """).show(truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()