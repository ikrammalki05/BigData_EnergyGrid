
import json
import time
import pandas as pd

from kafka import KafkaProducer
from kafka.errors import KafkaError


# ==========================================
# CONFIGURATION
# ==========================================

KAFKA_SERVER = "localhost:9092"
TOPIC_NAME = "smartgrid-consumption"

PARQUET_PATH = "../data/processed/london_smart_meters.parquet"

# Nombre de mesures à envoyer pour notre premier test
MAX_MESSAGES = 1000


# ==========================================
# CONNEXION AU BROKER KAFKA
# ==========================================

producer = KafkaProducer(
    bootstrap_servers=KAFKA_SERVER,
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    acks="all",
    retries=3
)

print("[OK] Connexion au broker Kafka")


# ==========================================
# LECTURE DU FICHIER PARQUET
# ==========================================

print("[INFO] Lecture des données Parquet...")

df = pd.read_parquet(
    PARQUET_PATH,
    columns=["series_name", "timestamp", "consumption"]
)

# Limiter le premier test à 1000 mesures
df = df.head(MAX_MESSAGES)

print(f"[INFO] {len(df)} mesures à envoyer")


# ==========================================
# ENVOI DES MESSAGES
# ==========================================

try:
    for index, row in df.iterrows():

        message = {
            "series_name": row["series_name"],
            "timestamp": row["timestamp"].isoformat(),
            "consumption": float(row["consumption"])
        }

        producer.send(TOPIC_NAME, value=message)

        if (index + 1) % 100 == 0:
            print(f"[INFO] {index + 1} messages envoyés")

    producer.flush()

    print("[SUCCESS] Envoi terminé !")

except KafkaError as error:
    print(f"[ERROR] Erreur Kafka : {error}")

finally:
    producer.close()
