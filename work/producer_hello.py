from kafka import KafkaProducer
import json

def main():
    producer = KafkaProducer(
        bootstrap_servers="kafka:9092",
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )

    msg = {"msg": "Hello Kafka"}
    print("Sending:", msg)
    producer.send("weather_stream", msg)
    producer.flush()
    print("Done.")

if __name__ == "__main__":
    main()
