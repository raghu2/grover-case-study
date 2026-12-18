import json
import os
from concurrent.futures import ThreadPoolExecutor

import boto3
import duckdb

BUCKET = "events"
DB_PATH = "/data/warehouse.duckdb"
WORKERS = 10  # boto3 keeps 10 connections open by default, so more threads wouldn't help
COLUMNS = ["event_id", "event_type", "user_id", "product_name", "category", "amount", "currency", "country", "device", "event_ts"]

s3 = boto3.client("s3", endpoint_url=os.getenv("S3_ENDPOINT", "http://s3:9000"))


def setup(db):
    db.execute(
        """CREATE TABLE IF NOT EXISTS events (
            event_id VARCHAR PRIMARY KEY, event_type VARCHAR, user_id VARCHAR,
            product_name VARCHAR, category VARCHAR, amount DOUBLE, currency VARCHAR,
            country VARCHAR, device VARCHAR, event_ts TIMESTAMP)"""
    )
    db.execute("CREATE TABLE IF NOT EXISTS loaded_files (key VARCHAR PRIMARY KEY)")


def list_keys():
    paginator = s3.get_paginator("list_objects_v2")
    return [o["Key"] for page in paginator.paginate(Bucket=BUCKET, Prefix="raw/") for o in page.get("Contents", [])]


def fetch(key):
    return s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()


def load_file(db, key, body):
    events = json.loads(body)["events"]
    rows = [tuple(e[c] for c in COLUMNS) for e in events]
    # safe to retry: if a file was only half loaded, the next run skips the rows that are already there
    db.executemany(f"INSERT INTO events VALUES ({', '.join('?' * len(COLUMNS))}) ON CONFLICT (event_id) DO NOTHING", rows)
    db.execute("INSERT INTO loaded_files VALUES (?)", [key])


def main():
    db = duckdb.connect(DB_PATH)
    setup(db)
    done = {r[0] for r in db.execute("SELECT key FROM loaded_files").fetchall()}
    keys = list_keys()
    new_keys = [k for k in keys if k not in done]
    print(f"Found {len(keys)} files in S3: {len(keys) - len(new_keys)} already loaded, {len(new_keys)} new")

    failed = 0
    # download in parallel, but only write to DuckDB from this thread (it allows one writer at a time)
    # ponytail: holds all downloaded bodies in memory, chunk if one run exceeds ~1 GB
    with ThreadPoolExecutor(WORKERS) as pool:
        futures = [pool.submit(fetch, k) for k in new_keys]
        for key, future in zip(new_keys, futures):
            try:
                load_file(db, key, future.result())
            except Exception as exc:
                # a failed file isn't marked as loaded, so the next run tries it again
                failed += 1
                print(f"Skipping {key}: {type(exc).__name__}: {exc}")

    print(f"Done: {len(new_keys) - failed} loaded, {failed} skipped")
    print("Events per day:")
    for day, n in db.execute("SELECT event_ts::DATE, count(*) FROM events GROUP BY 1 ORDER BY 1").fetchall():
        print(f"  {day}: {n}")


if __name__ == "__main__":
    main()
