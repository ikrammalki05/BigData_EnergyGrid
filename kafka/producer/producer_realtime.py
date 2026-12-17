
import json
import time
from pathlib import Path

import pyarrow.parquet as pq
from kafka import KafkaProducer


# ==========================================
# CONFIGURATION
# ==========================================

KAFKA_SERVER = "localhost:9092"
TOPIC_NAME = "smartgrid-consumption"

# Chemin absolu vers le fichier Parquet
PROJECT_ROOT = Path(__file__).resolve().parents[2]
PARQUET_PATH = (
    PROJECT_ROOT
    / "data"
    / "processed"
    / "london_smart_meters.parquet"
)

MAX_MESSAGES = 20
INTERVAL_SECONDS = 1


# ==========================================
# CONNEXION KAFKA
# ==========================================

producer = KafkaProducer(
    bootstrap_servers=KAFKA_SERVER,
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    key_serializer=lambda key: key.encode("utf-8"),
    acks="all",
    retries=3
)

print("[OK] Producer connecté à Kafka")


# ==========================================
# LECTURE PAR LOTS DU PARQUET
# ==========================================

parquet_file = pq.ParquetFile(PARQUET_PATH)

print("[INFO] Démarrage de la simulation temps réel")

count = 0

try:
    for batch in parquet_file.iter_batches(
        batch_size=100,
        columns=["series_name", "timestamp", "consumption"]
    ):
        for row in batch.to_pylist():

            message = {
                "series_name": row["series_name"],
                "timestamp": row["timestamp"].isoformat(),
                "consumption": float(row["consumption"])
            }

            producer.send(
                TOPIC_NAME,
                key=message["series_name"],
                value=message
            )

            count += 1

            print(
                f"[ENVOI {count}] "
                f"Compteur={message['series_name']} | "
                f"Consommation={message['consumption']:.3f} kWh"
            )

            time.sleep(INTERVAL_SECONDS)

            if count >= MAX_MESSAGES:
                break

        if count >= MAX_MESSAGES:
            break

    producer.flush()
    print(f"\n[SUCCESS] {count} mesures envoyées")

except Exception as error:
    print(f"[ERROR] {error}")

finally:
    producer.close()
