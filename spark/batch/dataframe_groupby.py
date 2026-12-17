
import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg, sum, max, min, count, round, desc
)

# 1. Initialisation Spark
spark = (
    SparkSession.builder
    .appName("SmartGrid-GroupBy")
    .master("local[2]")
    .config("spark.ui.enabled", "false")
    .config("spark.pyspark.python", sys.executable)
    .getOrCreate()
)

print("[1] Spark démarré !", flush=True)

# 2. Lecture du dataset
df = spark.read.parquet(
    "data/processed/london_smart_meters.parquet"
)

print("[2] Dataset chargé !", flush=True)

# 3. Agrégation par compteur
stats = (
    df.groupBy("series_name")
    .agg(
        count("consumption").alias("nombre_mesures"),
        round(avg("consumption"), 4).alias("consommation_moyenne"),
        round(sum("consumption"), 2).alias("consommation_totale"),
        round(max("consumption"), 3).alias("consommation_max"),
        round(min("consumption"), 3).alias("consommation_min")
    )
)

print("[3] Statistiques par compteur :", flush=True)

# 4. Afficher les premiers compteurs
stats.orderBy("series_name").show(10, truncate=False)

# 5. Top 10 des moyennes les plus élevées
print("[4] Top 10 des compteurs :", flush=True)

stats.orderBy(
    desc("consommation_moyenne")
).show(10, truncate=False)

# 6. Nombre de compteurs analysés
print("[5] Nombre de compteurs :", stats.count(), flush=True)

spark.stop()

print("[6] Spark arrêté correctement.")
