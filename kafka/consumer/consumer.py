
import json

from kafka import KafkaConsumer
from kafka.errors import KafkaError


# ==========================================
# CONFIGURATION
# ==========================================

KAFKA_SERVER = "localhost:9092"
TOPIC_NAME = "smartgrid-consumption"

# ==========================================
# CONNEXION AU TOPIC
# ==========================================

consumer = KafkaConsumer(
    TOPIC_NAME,
    bootstrap_servers=KAFKA_SERVER,
    auto_offset_reset="latest",
    enable_auto_commit=True,
    group_id="smartgrid-realtime-group",
    value_deserializer=lambda value: json.loads(value.decode("utf-8"))
)

print("[OK] Consumer connecté à Kafka")
print("[INFO] En attente des messages...\n")


# ==========================================
# LECTURE DES MESSAGES
# ==========================================

try:
    count = 0

    for message in consumer:

        data = message.value
        count += 1

        print(f"Message {count}")
        print(f"  Compteur     : {data['series_name']}")
        print(f"  Timestamp    : {data['timestamp']}")
        print(f"  Consommation : {data['consumption']} kWh")
        print("-" * 45)

        # Le Consumer continue à écouter les nouveaux messages

except KeyboardInterrupt:
    print("\n[INFO] Arrêt demandé")

except KafkaError as error:
    print(f"[ERROR] Erreur Kafka : {error}")

finally:
    consumer.close()
    print("[INFO] Consumer arrêté")
