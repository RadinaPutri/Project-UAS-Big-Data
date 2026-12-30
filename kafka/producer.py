import csv
import json
import time
from kafka import KafkaProducer

TOPIC = "nyc-taxi-trips"
CSV_FILE = "yellow_tripdata_cleaned.csv"

MAX_ROWS = 100  # uji coba cepat 100 baris (ubah ke None untuk kirim semua)

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    key_serializer=lambda k: str(k).encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

sent = 0
with open(CSV_FILE, mode="r", encoding="utf-8") as file:
    reader = csv.DictReader(file)
    for row in reader:
        key = row["PULocationID"]
        producer.send(TOPIC, key=key, value=row)
        sent += 1
        print(f"Terkirim #{sent} | Key zona: {key} | Pickup: {row['tpep_pickup_datetime']}")
        time.sleep(0.05)

        if MAX_ROWS and sent >= MAX_ROWS:
            break

producer.flush()
producer.close()
print(f"Selesai! Total event dikirim: {sent}")
