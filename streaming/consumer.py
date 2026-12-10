import argparse
import json
import signal
import time
from datetime import datetime, timezone

import pyodbc
from confluent_kafka import Consumer, KafkaError, Producer

from config.config import CONNECTION_STRING
from streaming.settings import BOOTSTRAP, DLQ_TOPIC, GROUP_ID, TOPIC

BATCH_SIZE = 500
BATCH_SECONDS = 5.0
ASSIGN_TIMEOUT = 90          # max seconds to wait for partitions in --drain mode

INSERT_SQL = """
INSERT INTO stream.trip_updates_raw
(event_id, event_type, event_time, city_id, service_date, vehicle_run_id,
 global_trip_id, global_stop_id, stop_sequence, scheduled_arrival_seconds,
 delay_seconds, schedule_relationship, event_source, kafka_topic,
 kafka_partition, kafka_offset, raw_payload)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""


def parse_time(text):
    dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    return dt.astimezone(timezone.utc).replace(tzinfo=None)


def to_row(msg):
    raw = msg.value().decode("utf-8")
    e = json.loads(raw)
    return (
        e["event_id"],
        e.get("event_type", "trip_update"),
        parse_time(e["event_time"]),
        int(e["city_id"]),
        e["service_date"],
        e.get("vehicle_run_id"),
        e["global_trip_id"],
        e.get("global_stop_id"),
        e.get("stop_sequence"),
        e.get("scheduled_arrival_seconds"),
        e.get("delay_seconds"),
        e.get("schedule_relationship", "SCHEDULED"),
        e.get("event_source", "simulator"),
        msg.topic(),
        msg.partition(),
        msg.offset(),
        raw[:4000],
    )


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--drain",
        action="store_true",
        help="Consume until the topic is caught up (2 consecutive empty polls after partitions "
             "are assigned), then exit",
    )
    args = ap.parse_args()

    state = {"assigned": False}

    def on_assign(_consumer, partitions):
        state["assigned"] = True
        print(f"Assigned partitions: {[p.partition for p in partitions]}")

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([TOPIC], on_assign=on_assign)

    dlq = Producer({"bootstrap.servers": BOOTSTRAP})

    conn = pyodbc.connect(CONNECTION_STRING)
    cur = conn.cursor()
    cur.fast_executemany = True

    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    if hasattr(signal, "SIGBREAK"):
        signal.signal(signal.SIGBREAK, stop)

    total = rejected = empty_polls = 0
    started = time.time()
    print(f"Consuming {TOPIC} as group {GROUP_ID} (drain={args.drain}).")

    try:
        while running:
            msgs = consumer.consume(num_messages=BATCH_SIZE, timeout=BATCH_SECONDS)

            if not msgs:
                if args.drain:
                    if not state["assigned"]:
                        # group join / rebalance can take longer than one poll: keep waiting
                        if time.time() - started > ASSIGN_TIMEOUT:
                            print("No partitions assigned in time. Exiting.")
                            break
                        continue
                    empty_polls += 1
                    if empty_polls >= 2:
                        print("Topic drained. Exiting.")
                        break
                continue

            empty_polls = 0
            rows, seen, handled = [], set(), 0
            for m in msgs:
                if m.error():
                    if m.error().code() != KafkaError._PARTITION_EOF:
                        print("Kafka error:", m.error())
                    continue
                handled += 1
                try:
                    row = to_row(m)
                except Exception as exc:
                    rejected += 1
                    print(f"Rejected offset {m.offset()}: {exc}")
                    dlq.produce(DLQ_TOPIC, key=m.key(), value=m.value(),
                                headers=[("error", str(exc)[:500].encode("utf-8")),
                                         ("source_partition", str(m.partition()).encode()),
                                         ("source_offset", str(m.offset()).encode())])
                    continue
                if row[0] in seen:
                    continue
                seen.add(row[0])
                rows.append(row)

            try:
                if rows:
                    cur.executemany(INSERT_SQL, rows)
                    conn.commit()
                    total += len(rows)
                dlq.flush(10)
            except Exception:
                conn.rollback()
                raise                                  # offsets stay uncommitted -> batch is replayed

            if handled:
                # commit after SQL commit; also when the whole batch was rejected (now in the DLQ)
                consumer.commit(asynchronous=False)
                print(f"batch={len(rows)} total_inserted={total} rejected={rejected}")
    finally:
        consumer.close()
        conn.close()
        print(f"Consumer stopped. total_inserted={total} rejected={rejected}")


if __name__ == "__main__":
    main()
