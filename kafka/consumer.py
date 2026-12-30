import json
import os
from kafka import KafkaConsumer

TOPIC = "nyc-taxi-trips"
GROUP_ID = "taxi-landing-consumer"
OUTPUT_DIR = os.path.join("landing_zone", "trips")
OUTPUT_FILE = os.path.join(OUTPUT_DIR, "trips_batch.jsonl")

os.makedirs(OUTPUT_DIR, exist_ok=True)

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers="localhost:9092",
    group_id=GROUP_ID,
    auto_offset_reset="earliest",
    enable_auto_commit=False,  # commit manual setelah data aman tersimpan
    key_deserializer=lambda k: k.decode("utf-8") if k else None,
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
)

print(f"Consumer aktif mendengarkan topic '{TOPIC}' (group: {GROUP_ID})...")
print(f"Data akan disimpan ke: {OUTPUT_FILE}")

received = 0
with open(OUTPUT_FILE, mode="a", encoding="utf-8") as f:
    try:
        for msg in consumer:
            f.write(json.dumps(msg.value) + "\n")
            f.flush()
            consumer.commit()  # commit manual setelah ditulis ke file
            received += 1
            print(
                f"Diterima #{received} | Partition: {msg.partition} | "
                f"Offset: {msg.offset} | Key zona: {msg.key} | "
                f"Pickup: {msg.value.get('tpep_pickup_datetime')}"
            )
    except KeyboardInterrupt:
        print(f"\nConsumer dihentikan. Total event diterima: {received}")
    finally:
        consumer.close()
