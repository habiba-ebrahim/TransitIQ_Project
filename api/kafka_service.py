"""One shared Kafka producer for the API (manual events + health)."""
import json
import threading
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer

from streaming.settings import BOOTSTRAP, TOPIC


class KafkaPublishError(Exception):
    pass


_producer = None
_lock = threading.Lock()

STATS = {"manual_published": 0, "manual_failed": 0, "last_event": None, "last_published_at": None}


def get_producer():
    global _producer
    with _lock:
        if _producer is None:
            _producer = Producer({
                "bootstrap.servers": BOOTSTRAP,
                "enable.idempotence": True,
                "acks": "all",
                "message.timeout.ms": 8000,
            })
        return _producer


def build_event(data):
    """Turn a validated request into the same JSON the simulator publishes."""
    now = datetime.now(timezone.utc)
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "trip_update",
        "event_source": "manual",
        "event_time": now.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
        "city_id": data["city_id"],
        "service_date": now.strftime("%Y-%m-%d"),
        "vehicle_run_id": str(uuid.uuid4()),
        "global_trip_id": data["global_trip_id"],
        "global_stop_id": data["global_stop_id"],
        "stop_sequence": data["stop_sequence"],
        "scheduled_arrival_seconds": data.get("scheduled_arrival_seconds"),
        "delay_seconds": data.get("delay_seconds"),
        "schedule_relationship": data["schedule_relationship"],
    }


def publish_event(event):
    """Publish one event and wait for the broker acknowledgement."""
    result = {}

    def on_delivery(err, msg):
        if err is not None:
            result["error"] = str(err)
        else:
            result["partition"] = msg.partition()
            result["offset"] = msg.offset()

    producer = get_producer()
    try:
        producer.produce(TOPIC, key=event["global_trip_id"].encode("utf-8"),
                         value=json.dumps(event).encode("utf-8"), on_delivery=on_delivery)
    except Exception as exc:
        STATS["manual_failed"] += 1
        raise KafkaPublishError(f"Could not queue the message: {exc}")

    pending = producer.flush(8)
    if pending or "error" in result:
        STATS["manual_failed"] += 1
        raise KafkaPublishError(result.get("error", "Kafka did not acknowledge the message in time. Is the broker running?"))

    STATS["manual_published"] += 1
    STATS["last_event"] = event
    STATS["last_published_at"] = event["event_time"]
    return {"event_id": event["event_id"], "topic": TOPIC, "event_time": event["event_time"], **result}


def kafka_health():
    try:
        md = get_producer().list_topics(TOPIC, timeout=3)
        topic = md.topics.get(TOPIC)
        return {"status": "ok", "topic": TOPIC,
                "topic_exists": topic is not None and topic.error is None,
                "brokers": len(md.brokers)}
    except Exception as exc:
        return {"status": "down", "topic": TOPIC, "error": str(exc)[:200]}