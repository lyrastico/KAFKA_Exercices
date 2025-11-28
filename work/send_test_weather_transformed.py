from kafka import KafkaProducer
import json

producer = KafkaProducer(
    bootstrap_servers="kafka:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

msg = {"test": "hello_from_test"}
print("Sending:", msg)
producer.send("weather_transformed", msg)
producer.flush()
print("Done.")


