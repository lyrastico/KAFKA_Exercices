import os
import json
from kafka import KafkaConsumer

KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
TOPIC = "weather_transformed"
HDFS_BASE = "/hdfs-data"  # volume monté dans docker-compose

def ensure_dir(path: str):
    os.makedirs(path, exist_ok=True)

def main():
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        group_id="hdfs-alert-writer"
    )

    print(f"Listening on '{TOPIC}' and writing to {HDFS_BASE}/{{country}}/{{city}}/alerts.json ...")

    for msg in consumer:
        data = msg.value

        country = data.get("country", "unknown_country")
        city = data.get("city", "unknown_city")

        dir_path = os.path.join(HDFS_BASE, country, city)
        ensure_dir(dir_path)

        file_path = os.path.join(dir_path, "alerts.json")

        # une ligne JSON par alerte
        with open(file_path, "a", encoding="utf-8") as f:
            f.write(json.dumps(data) + "\n")

        print(f"Wrote alert to {file_path}: {data}")

if __name__ == "__main__":
    main()

