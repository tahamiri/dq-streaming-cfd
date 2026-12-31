"""Consume the stream topic and insert into ClickHouse (own DB)."""
import json
import time

import clickhouse_connect
from kafka import KafkaConsumer

TOPIC = "tahamiri-dq-streaming-cfd"
DB = "dq_streaming_cfd"


def main():
    client = clickhouse_connect.get_client(host="localhost", port=8123)
    client.command(f"CREATE DATABASE IF NOT EXISTS {DB}")
    client.command(f"DROP TABLE IF EXISTS {DB}.orders")
    client.command(f"""
        CREATE TABLE {DB}.orders (
            id UInt32,
            zip String,
            city String,
            state String,
            product_category String,
            price Float64,
            phase UInt8,
            is_true_violation UInt8,
            is_drift_record UInt8
        ) ENGINE = MergeTree() ORDER BY id
    """)

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers="localhost:9092",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=15000,
        api_version=(3, 7, 0),
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )

    batch = []
    n = 0
    t0 = time.time()
    cols = ["id", "zip", "city", "state", "product_category", "price",
            "phase", "is_true_violation", "is_drift_record"]

    def flush():
        nonlocal batch
        if batch:
            client.insert(f"{DB}.orders", batch, column_names=cols)
            batch = []

    for msg in consumer:
        r = msg.value
        batch.append([
            r["id"], r["zip"], r["city"], r["state"], r["product_category"],
            r["price"], r["phase"], int(r["is_true_violation"]), int(r["is_drift_record"]),
        ])
        n += 1
        if len(batch) >= 2000:
            flush()
        if n % 10000 == 0:
            print(f"  consumed {n}...")
    flush()

    cnt = client.query(f"SELECT count() FROM {DB}.orders").result_rows[0][0]
    print(f"Consumed {n} records in {time.time()-t0:.1f}s; ClickHouse row count = {cnt}")


if __name__ == "__main__":
    main()
