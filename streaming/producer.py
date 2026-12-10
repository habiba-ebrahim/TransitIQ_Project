"""Simulated GTFS-Realtime-like trip updates -> Kafka topic."""
import argparse
import json
import random
import signal
import time
import uuid
from datetime import datetime, timedelta, timezone

import pyodbc
from confluent_kafka import Producer

from config.config import CONNECTION_STRING
from streaming.create_topic import ensure_topics
from streaming.settings import BOOTSTRAP, TOPIC

SCHEDULE_SQL = """
WITH sample_trips AS (
    SELECT TOP (?) global_trip_id
    FROM staging.stg_trips
    WHERE city_id = ? AND global_trip_id IS NOT NULL
    ORDER BY NEWID()
)
SELECT st.global_trip_id, st.global_stop_id, st.stop_sequence,
       st.effective_arrival_seconds AS scheduled_arrival_seconds
FROM staging.stg_stop_times st
JOIN sample_trips t ON t.global_trip_id = st.global_trip_id
WHERE st.city_id = ? AND st.stop_sequence IS NOT NULL
ORDER BY st.global_trip_id, st.stop_sequence
"""


def load_schedule(city_id, n_trips):
    """Return {global_trip_id: [(stop_id, stop_sequence, scheduled_arrival_seconds), ...]}."""
    conn = pyodbc.connect(CONNECTION_STRING)
    cur = conn.cursor()
    cur.execute(SCHEDULE_SQL, n_trips, city_id, city_id)
    trips = {}
    for trip_id, stop_id, seq, sched in cur.fetchall():
        trips.setdefault(trip_id, []).append((stop_id, seq, sched))
    conn.close()
    return {t: s for t, s in trips.items() if len(s) >= 2}


class VehicleRun:
    """One vehicle driving one scheduled trip, stop by stop."""

    def __init__(self, trip_id, stops):
        self.trip_id = trip_id
        self.stops = stops
        self.idx = 0
        self.run_id = str(uuid.uuid4())
        self.delay = random.randint(-60, 180)          # seconds

    @property
    def finished(self):
        return self.idx >= len(self.stops)

    def next_event(self, city_id, now, late_rate):
        stop_id, seq, sched = self.stops[self.idx]
        self.idx += 1

        # delay random walk, with an occasional incident
        self.delay += random.gauss(8, 25)
        if random.random() < 0.01:
            self.delay += random.randint(120, 600)
        self.delay = max(-120, min(1800, self.delay))

        skipped = random.random() < 0.01
        event_time = now
        if random.random() < late_rate:                  # late-arriving event
            event_time = now - timedelta(minutes=random.randint(5, 30))

        return {
            "event_id": str(uuid.uuid4()),
            "event_type": "trip_update",
            "event_source": "simulator",
            "event_time": event_time.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
            "city_id": city_id,
            "service_date": now.strftime("%Y-%m-%d"),
            "vehicle_run_id": self.run_id,
            "global_trip_id": self.trip_id,
            "global_stop_id": stop_id,
            "stop_sequence": int(seq),
            "scheduled_arrival_seconds": None if sched is None else int(sched),
            "delay_seconds": None if skipped else int(round(self.delay)),
            "schedule_relationship": "SKIPPED" if skipped else "SCHEDULED",
        }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--city-id", type=int, default=2, help="2 = Cairo")
    ap.add_argument("--trips", type=int, default=300, help="sample size of scheduled trips")
    ap.add_argument("--active", type=int, default=40, help="vehicles running at the same time")
    ap.add_argument("--rate", type=float, default=20, help="events per second")
    ap.add_argument("--dup-rate", type=float, default=0.02, help="share of duplicated events")
    ap.add_argument("--late-rate", type=float, default=0.03, help="share of late-arriving events")
    ap.add_argument("--max-events", type=int, default=0, help="stop after N events (0 = run forever)")
    args = ap.parse_args()

    schedule = load_schedule(args.city_id, args.trips)
    if not schedule:
        raise SystemExit("No schedule found. Check city id and that staging views exist.")
    trip_ids = list(schedule)
    print(f"Loaded {len(trip_ids)} trips for city_id={args.city_id}")

    try:
        ensure_topics()
    except Exception as exc:                          # broker may still be starting; do not crash
        print(f"Topic check skipped: {exc}")

    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "enable.idempotence": True,
        "acks": "all",
        "linger.ms": 50,
    })
    errors = []

    def on_delivery(err, msg):
        if err is not None:
            errors.append(str(err))

    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)               # API stop uses SIGINT on Linux; must reach flush()
    if hasattr(signal, "SIGBREAK"):
        signal.signal(signal.SIGBREAK, stop)

    vehicles = [VehicleRun(t, schedule[t]) for t in random.sample(trip_ids, min(args.active, len(trip_ids)))]
    sent = dups = 0
    started = time.time()

    while running and (args.max_events == 0 or sent < args.max_events):
        i = random.randrange(len(vehicles))
        v = vehicles[i]
        if v.finished:                                   # start a new run on another trip
            t = random.choice(trip_ids)
            vehicles[i] = v = VehicleRun(t, schedule[t])

        event = v.next_event(args.city_id, datetime.now(timezone.utc), args.late_rate)
        payload = json.dumps(event).encode("utf-8")
        producer.produce(TOPIC, key=event["global_trip_id"].encode("utf-8"), value=payload,
                         on_delivery=on_delivery)
        sent += 1
        if random.random() < args.dup_rate:              # duplicate, same event_id
            producer.produce(TOPIC, key=event["global_trip_id"].encode("utf-8"), value=payload,
                             on_delivery=on_delivery)
            dups += 1
        producer.poll(0)

        if sent % 200 == 0:
            print(f"sent={sent} duplicates={dups} errors={len(errors)} elapsed={time.time()-started:.0f}s")
        time.sleep(1.0 / args.rate)

    producer.flush(10)
    print(f"Stopped. sent={sent} duplicates={dups} delivery_errors={len(errors)}")


if __name__ == "__main__":
    main()