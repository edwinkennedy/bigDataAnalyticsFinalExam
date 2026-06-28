"""
load_sessions.py — Loads session data into HBase (`user_sessions` table) and
derives daily product metrics into `product_daily_metrics`.

Row key design (see ../DESIGN_NOTES.md):
  user_sessions:        <user_id>_<reverse_timestamp>
  product_daily_metrics: <product_id>_<date>

Requires the HBase Docker container running with Thrift on port 9090.

Run:
    python load_sessions.py
"""
import glob
import json
import os
from collections import defaultdict

import happybase

DATA_DIR = os.path.join(os.path.dirname(__file__), "..", "data")
HBASE_HOST = "localhost"
HBASE_PORT = 9090

# Cap how many sessions we load for the project demo — adjust as needed.
MAX_SESSIONS_TO_LOAD = 2000000
REVERSE_EPOCH_BASE = 9999999999


def reverse_timestamp(iso_timestamp):
    from datetime import datetime
    dt = datetime.fromisoformat(iso_timestamp)
    epoch = int(dt.timestamp())
    return REVERSE_EPOCH_BASE - epoch


def load_session_files():
    pattern = os.path.join(DATA_DIR, "sessions_*.json")
    files = sorted(glob.glob(pattern))
    if not files:
        # fall back to a single sessions.json if that's what was generated
        single = os.path.join(DATA_DIR, "sessions.json")
        if os.path.exists(single):
            files = [single]
    for f in files:
        with open(f, "r") as fh:
            for session in json.load(fh):
                yield session


def main():
    conn = happybase.Connection(HBASE_HOST, port=HBASE_PORT)
    sessions_table = conn.table("user_sessions")
    metrics_table = conn.table("product_daily_metrics")

    # In-memory accumulator for product daily metrics (views/cart_adds/purchases)
    # before writing as HBase counters in one batch.
    daily_metrics = defaultdict(lambda: {"views": 0, "cart_adds": 0, "purchases": 0, "revenue": 0.0})

    loaded = 0
    with sessions_table.batch(batch_size=1000) as batch:
        for session in load_session_files():
            if loaded >= MAX_SESSIONS_TO_LOAD:
                break

            row_key = f"{session['user_id']}_{reverse_timestamp(session['start_time'])}".encode()

            row_data = {
                b"meta:start_time": session["start_time"].encode(),
                b"meta:end_time": session["end_time"].encode(),
                b"meta:duration_seconds": str(session["duration_seconds"]).encode(),
                b"meta:device_type": session["device_profile"]["type"].encode(),
                b"meta:os": session["device_profile"]["os"].encode(),
                b"meta:browser": session["device_profile"]["browser"].encode(),
                b"meta:referrer": session["referrer"].encode(),
                b"meta:conversion_status": session["conversion_status"].encode(),
                b"geo:city": session["geo_data"]["city"].encode(),
                b"geo:state": session["geo_data"]["state"].encode(),
                b"geo:country": session["geo_data"]["country"].encode(),
                b"geo:ip_address": session["geo_data"]["ip_address"].encode(),
                b"cart:contents": json.dumps(session.get("cart_contents", {})).encode(),
            }

            for i, page in enumerate(session.get("page_views", [])):
                row_data[f"pages:{i}".encode()] = json.dumps(page).encode()

                # Accumulate product daily metrics from page views
                if page.get("product_id"):
                    date = page["timestamp"][:10]
                    key = (page["product_id"], date)
                    if page["page_type"] == "product_detail":
                        daily_metrics[key]["views"] += 1

            for product_id, info in session.get("cart_contents", {}).items():
                date = session["start_time"][:10]
                daily_metrics[(product_id, date)]["cart_adds"] += info.get("quantity", 0)

            batch.put(row_key, row_data)
            loaded += 1

            if loaded % 20000 == 0:
                print(f"Loaded {loaded:,} sessions into HBase...")

    print(f"Finished loading {loaded:,} sessions into user_sessions table.")

    # Write aggregated daily product metrics as a second batch
    print(f"Writing {len(daily_metrics):,} product-daily-metric rows...")
    with metrics_table.batch(batch_size=1000) as batch:
        for (product_id, date), metrics in daily_metrics.items():
            row_key = f"{product_id}_{date}".encode()
            batch.put(row_key, {
                b"counts:views": str(metrics["views"]).encode(),
                b"counts:cart_adds": str(metrics["cart_adds"]).encode(),
                b"counts:purchases": str(metrics["purchases"]).encode(),
                b"counts:revenue": str(metrics["revenue"]).encode(),
            })

    print("Done loading HBase tables.")


if __name__ == "__main__":
    main()
