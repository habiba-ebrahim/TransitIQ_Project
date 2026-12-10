"""Idempotently create the main topic (3 partitions) and the dead-letter topic.

Run manually:  python -m streaming.create_topic
The producer also calls ensure_topics() on start-up.
"""
from confluent_kafka.admin import AdminClient, NewTopic

from streaming.settings import BOOTSTRAP, DLQ_TOPIC, NUM_PARTITIONS, TOPIC


def ensure_topics(bootstrap=BOOTSTRAP, partitions=NUM_PARTITIONS):
    admin = AdminClient({"bootstrap.servers": bootstrap})
    md = admin.list_topics(timeout=10)

    wanted = {TOPIC: partitions, DLQ_TOPIC: 1}
    missing = [NewTopic(t, num_partitions=n, replication_factor=1)
               for t, n in wanted.items() if t not in md.topics]

    for name, fut in admin.create_topics(missing).items() if missing else []:
        try:
            fut.result()
            print(f"Created topic {name}")
        except Exception as exc:                     # e.g. created concurrently
            print(f"Topic {name}: {exc}")

    existing = md.topics.get(TOPIC)
    if existing is not None and len(existing.partitions) != partitions:
        print(f"WARNING: {TOPIC} has {len(existing.partitions)} partition(s), expected {partitions}. "
              "Delete and recreate the topic to change this.")


if __name__ == "__main__":
    ensure_topics()
