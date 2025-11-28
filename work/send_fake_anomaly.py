import json
from kafka import KafkaProducer
from datetime import datetime

KAFKA_BOOTSTRAP = "kafka:9092"
TOPIC = "weather_transformed"

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

now = datetime.utcnow().replace(microsecond=0).isoformat()

msg = {
    "city": "Paris",
    "country": "France",
    "latitude": 48.85341,
    "longitude": 2.3488,
    "event_time": now,          # ex: 2025-11-27T18:58:00
    "temperature": 50.0,        # énorme canicule -> devrait déclencher une anomalie
    "windspeed": 5.0,
    "winddirection": 180.0,
    "wind_alert_level": "level_0",
    "heat_alert_level": "level_2",
    "processing_time": now + "Z"
}

print("Sending fake anomaly message:", msg)
producer.send(TOPIC, msg)
producer.flush()
print("Done.")

