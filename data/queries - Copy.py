"""
queries.py — Two non-trivial MongoDB aggregation pipelines (Part 1 requirement),
plus a bonus revenue-by-category pipeline.

Run:
    python queries.py
"""
from pymongo import MongoClient
import pprint
from collections import defaultdict

MONGO_URI = "mongodb://localhost:27017"
DB_NAME = "ecommerce"


def top_selling_products(db, limit=10):
    """
    Product popularity analysis: top-selling products by total quantity sold,
    using $unwind on transaction line items + $group + $sort.
    """
    pipeline = [
        {"$unwind": "$items"},
        {"$group": {
            "_id": "$items.product_id",
            "total_quantity_sold": {"$sum": "$items.quantity"},
            "total_revenue": {"$sum": "$items.subtotal"},
            "num_orders": {"$sum": 1}
        }},
        {"$sort": {"total_quantity_sold": -1}},
        {"$limit": limit},
        {"$lookup": {
            "from": "products",
            "localField": "_id",
            "foreignField": "product_id",
            "as": "product_info"
        }},
        {"$unwind": {"path": "$product_info", "preserveNullAndEmptyArrays": True}},
        {"$project": {
            "product_id": "$_id",
            "product_name": "$product_info.name",
            "total_quantity_sold": 1,
            "total_revenue": {"$round": ["$total_revenue", 2]},
            "num_orders": 1
        }}
    ]
    return list(db.transactions.aggregate(pipeline))


def user_segmentation_by_spend(db):
    """
    Basic user segmentation by purchasing frequency / spend tier, using the
    denormalized purchase_summary embedded on each user document.
    """
    pipeline = [
        {"$bucket": {
            "groupBy": "$purchase_summary.total_spent",
            "boundaries": [0, 20000, 35000, 50000, 65000, 1000000],
            "default": "65000+",
            "output": {
                "user_count": {"$sum": 1},
                "avg_order_count": {"$avg": "$purchase_summary.order_count"},
                "avg_total_spent": {"$avg": "$purchase_summary.total_spent"}
            }
        }},
        {"$project": {
            "spend_bucket_floor": "$_id",
            "user_count": 1,
            "avg_order_count": {"$round": ["$avg_order_count", 2]},
            "avg_total_spent": {"$round": ["$avg_total_spent", 2]}
        }}
    ]
    return list(db.users.aggregate(pipeline))


def revenue_by_category(db):
    """
    Revenue analytics: total revenue by product category.

    Implementation note: an earlier version of this query joined
    transaction line items -> products -> categories via two $lookup
    stages directly in the aggregation pipeline. Over 500k+ transactions
    (and ~1M+ unwound line items), that double join was too slow/heavy for
    a single-node MongoDB instance and timed out.

    Instead, we do the expensive part (revenue per product_id) as a single
    cheap aggregation with NO joins, then map product_id -> category in
    Python using the small products/categories collections (~5,025 docs
    total) which fit comfortably in memory. This is both faster and a
    reasonable real-world pattern: push only the truly large-scale
    computation into the database, do small reference-data joins in the
    application layer.
    """
    # Step 1: revenue + units sold per product_id (no joins, fast)
    pipeline = [
        {"$unwind": "$items"},
        {"$group": {
            "_id": "$items.product_id",
            "total_revenue": {"$sum": "$items.subtotal"},
            "items_sold": {"$sum": "$items.quantity"}
        }}
    ]
    product_revenue = list(db.transactions.aggregate(pipeline, allowDiskUse=True))

    # Step 2: small in-memory lookup tables
    product_to_category = {
        p["product_id"]: p["category_id"]
        for p in db.products.find({}, {"_id": 0, "product_id": 1, "category_id": 1})
    }
    category_names = {
        c["category_id"]: c["name"]
        for c in db.categories.find({}, {"_id": 0, "category_id": 1, "name": 1})
    }

    # Step 3: roll product-level revenue up to category level in Python
    category_totals = defaultdict(lambda: {"total_revenue": 0.0, "items_sold": 0})
    for row in product_revenue:
        category_id = product_to_category.get(row["_id"])
        if category_id is None:
            continue
        category_totals[category_id]["total_revenue"] += row["total_revenue"]
        category_totals[category_id]["items_sold"] += row["items_sold"]

    results = [
        {
            "category_id": cat_id,
            "category_name": category_names.get(cat_id),
            "total_revenue": round(totals["total_revenue"], 2),
            "items_sold": totals["items_sold"],
        }
        for cat_id, totals in category_totals.items()
    ]
    results.sort(key=lambda r: r["total_revenue"], reverse=True)
    return results


def main():
    client = MongoClient(MONGO_URI, socketTimeoutMS=300000, connectTimeoutMS=300000)
    db = client[DB_NAME]

    print("\n=== Top 10 Selling Products (Pipeline 1) ===")
    pprint.pprint(top_selling_products(db))

    print("\n=== User Segmentation by Spend (Pipeline 2) ===")
    pprint.pprint(user_segmentation_by_spend(db))

    print("\n=== Revenue by Category (Bonus Pipeline) ===")
    pprint.pprint(revenue_by_category(db))


if __name__ == "__main__":
    main()