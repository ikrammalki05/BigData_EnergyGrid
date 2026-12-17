
import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession

# 1. Initialisation de Spark
spark = (
    SparkSession.builder
    .appName("SmartGrid-SparkSQL")
    .master("local[2]")
    .config("spark.ui.enabled", "false")
    .config("spark.pyspark.python", sys.executable)
    .getOrCreate()
)

print("[1] Spark démarré !", flush=True)

# 2. Lecture du dataset Parquet
df = spark.read.parquet(
    "data/processed/london_smart_meters.parquet"
)

print("[2] Dataset chargé !", flush=True)

# 3. Création d'une vue temporaire SQL
df.createOrReplaceTempView("smart_meters")

print("[3] Vue SQL créée : smart_meters", flush=True)

# 4. Première requête : afficher 10 mesures
print("\n[4] Premières mesures :")

spark.sql("""
    SELECT series_name, timestamp, consumption
    FROM smart_meters
    LIMIT 10
""").show(truncate=False)

# 5. Deuxième requête : consommations supérieures à 1 kWh
print("\n[5] Consommations supérieures à 1 kWh :")

spark.sql("""
    SELECT series_name, timestamp, consumption
    FROM smart_meters
    WHERE consumption > 1
    LIMIT 10
""").show(truncate=False)

# 6. Troisième requête : statistiques globales
print("\n[6] Statistiques globales :")

spark.sql("""
    SELECT
        COUNT(*) AS nombre_mesures,
        ROUND(AVG(consumption), 4) AS moyenne,
        MAX(consumption) AS maximum,
        MIN(consumption) AS minimum
    FROM smart_meters
""").show()

# 7. Quatrième requête : moyenne par compteur
print("\n[7] Consommation moyenne par compteur :")

spark.sql("""
    SELECT
        series_name,
        COUNT(*) AS nombre_mesures,
        ROUND(AVG(consumption), 4) AS moyenne
    FROM smart_meters
    GROUP BY series_name
    ORDER BY moyenne DESC
    LIMIT 10
""").show(truncate=False)

print("\n[8] Analyse SQL terminée.")

spark.stop()

print("[9] Spark arrêté correctement.")
