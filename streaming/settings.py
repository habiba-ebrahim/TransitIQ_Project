import os

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = "transit.trip_updates"
DLQ_TOPIC = os.getenv("KAFKA_DLQ_TOPIC", "transit.trip_updates.dlq")
NUM_PARTITIONS = int(os.getenv("KAFKA_NUM_PARTITIONS", "3"))
GROUP_ID = "transitiq-sqlserver-loader"
