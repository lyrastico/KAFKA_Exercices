import sys
import json
import uuid
from kafka import KafkaConsumer

def main():
    if len(sys.argv) < 2:
        print("Usage: python consumer.py <topic> [group_id]")
        sys.exit(1)

    topic = sys.argv[1]

    # Si tu passes un group_id en argument on l'utilise, sinon on en génère un aléatoire
    if len(sys.argv) >= 3:
        group_id = sys.argv[2]
    else:
        group_id = f"debug-{topic}-{uuid.uuid4().hex[:6]}"

    print(f"Using group_id = {group_id}")

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers="kafka:9092",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="earliest",   # repart du début si pas d'offset
        enable_auto_commit=False,       # on ne sauvegarde pas les offsets
        group_id=group_id
    )

    print(f"Consuming topic '{topic}' ... (Ctrl+C pour arrêter)")
    for msg in consumer:
        print(msg.value)

if __name__ == "__main__":
    main()
