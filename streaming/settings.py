import os

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = "transit.trip_updates"
GROUP_ID = "transitiq-sqlserver-loader"