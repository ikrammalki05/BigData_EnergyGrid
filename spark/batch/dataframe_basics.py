
import os
import sys

# Configuration Python pour Spark sous Windows
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, max, min, count

# 1. Initialisation de Spark
spark = (
    SparkSession.builder
    .appName("SmartGrid-DataFrames")
    .master("local[2]")
    .config("spark.ui.enabled", "false")
    .config("spark.pyspark.python", sys.executable)
    .getOrCreate()
)

print("\n[1] Spark démarré !", flush=True)

# 2. Lire notre dataset Parquet
file_path = "data/processed/london_smart_meters.parquet"

df = spark.read.parquet(file_path)

print("\n[2] DataFrame chargé !", flush=True)

# 3. Afficher le schéma
print("\n[3] Structure du DataFrame :")
df.printSchema()

# 4. Afficher les premières lignes
print("\n[4] Aperçu des données :")
df.show(5, truncate=False)

# 5. Nombre de lignes
print("\n[5] Nombre de mesures :")
print(df.count())

# 6. Sélectionner certaines colonnes
print("\n[6] Sélection des colonnes :")
df.select("series_name", "consumption").show(5)

# 7. Filtrer les consommations supérieures à 1 kWh
print("\n[7] Consommations supérieures à 1 kWh :")
df.filter(col("consumption") > 1).show(10)

# 8. Statistiques générales
print("\n[8] Statistiques de consommation :")
df.select(
    count("consumption").alias("nombre_mesures"),
    avg("consumption").alias("moyenne"),
    max("consumption").alias("maximum"),
    min("consumption").alias("minimum")
).show()

spark.stop()

print("\n[9] Spark arrêté correctement.")
