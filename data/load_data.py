"""
load_data.py — Loads the generated e-commerce dataset into MongoDB.

Schema decisions (see ../DESIGN_NOTES.md for full rationale):
  - products: embedded price_history array, category_id/subcategory_id as references
  - categories: kept separate (shared, hierarchical)
  - users: base profile + denormalized `purchase_summary` computed from transactions
  - transactions: embedded `items` array

Run:
    python load_data.py
"""
import json
import os
from collections import defaultdict
from pymongo import MongoClient, ASCENDING

DATA_DIR = os.path.join(os.path.dirname(__file__), "..", "data")
MONGO_URI = "mongodb://localhost:27017"
DB_NAME = "ecommerce"


def load_json(filename):
    path = os.path.join(DATA_DIR, filename)
    with open(path, "r") as f:
        return json.load(f)


def build_purchase_summary(transactions):
    """Pre-aggregate per-user purchase stats to embed into user documents."""
    summary = defaultdict(lambda: {"total_spent": 0.0, "order_count": 0, "last_order_date": None})
    for txn in transactions:
        u = summary[txn["user_id"]]
        u["total_spent"] += txn.get("total", 0.0)
        u["order_count"] += 1
        ts = txn.get("timestamp")
        if ts and (u["last_order_date"] is None or ts > u["last_order_date"]):
            u["last_order_date"] = ts
    for u in summary.values():
        u["total_spent"] = round(u["total_spent"], 2)
    return summary


def main():
    client = MongoClient(MONGO_URI)
    db = client[DB_NAME]

    print("Loading source JSON files...")
    categories = load_json("categories.json")
    products = load_json("products.json")
    users = load_json("users.json")
    transactions = load_json("transactions.json")

    print("Computing denormalized purchase summaries for users...")
    purchase_summary = build_purchase_summary(transactions)
    for user in users:
        s = purchase_summary.get(user["user_id"])
        user["purchase_summary"] = s if s else {
            "total_spent": 0.0, "order_count": 0, "last_order_date": None
        }

    # --- Wipe & reload collections (idempotent re-runs) ---
    for coll_name in ["categories", "products", "users", "transactions"]:
        db[coll_name].drop()

    print(f"Inserting {len(categories)} categories...")
    if categories:
        db.categories.insert_many(categories)

    print(f"Inserting {len(products)} products...")
    if products:
        db.products.insert_many(products)

    print(f"Inserting {len(users)} users...")
    if users:
        db.users.insert_many(users)

    print(f"Inserting {len(transactions)} transactions...")
    # Insert in chunks to avoid huge single batches on very large datasets
    CHUNK = 20000
    for i in range(0, len(transactions), CHUNK):
        db.transactions.insert_many(transactions[i:i + CHUNK])

    # --- Indexes supporting the query patterns we care about ---
    db.products.create_index([("category_id", ASCENDING)])
    db.products.create_index([("is_active", ASCENDING)])
    db.users.create_index([("user_id", ASCENDING)], unique=True)
    db.transactions.create_index([("user_id", ASCENDING)])
    db.transactions.create_index([("timestamp", ASCENDING)])
    db.transactions.create_index([("items.product_id", ASCENDING)])

    print("Done. Collections loaded: categories, products, users, transactions.")
    print("Open MongoDB Compass and connect to mongodb://localhost:27017 to inspect 'ecommerce' DB.")


if __name__ == "__main__":
    main()
