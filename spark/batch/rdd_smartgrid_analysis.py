
import os
import sys

# Configuration de Python pour Spark sous Windows
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession

# 1. Initialisation
spark = (
    SparkSession.builder
    .appName("SmartGrid-RDD-Analysis")
    .master("local[2]")
    .config("spark.ui.enabled", "false")
    .config("spark.pyspark.python", sys.executable)
    .getOrCreate()
)

sc = spark.sparkContext

# 2. Lecture du fichier Parquet
file_path = "data/processed/london_smart_meters.parquet"

print("\n[1] Lecture du dataset...", flush=True)

df = spark.read.parquet(file_path)

print("[2] Nombre de mesures :", df.count(), flush=True)

# 3. Conversion DataFrame vers RDD
rdd = df.select("series_name", "consumption").rdd

print("[3] RDD créé !", flush=True)
print("Nombre de partitions :", rdd.getNumPartitions())

# 4. Transformation : (compteur, consommation)
consumption_rdd = rdd.map(
    lambda row: (row["series_name"], row["consumption"])
)

# 5. Calculer somme et nombre de mesures par compteur
stats_rdd = consumption_rdd.mapValues(
    lambda value: (value, 1)
).reduceByKey(
    lambda a, b: (a[0] + b[0], a[1] + b[1])
)

# 6. Calculer la moyenne par compteur
average_rdd = stats_rdd.mapValues(
    lambda values: values[0] / values[1]
)

# 7. Afficher les 10 compteurs avec la moyenne la plus élevée
top10 = average_rdd.takeOrdered(
    10,
    key=lambda item: -item[1]
)

print("\n[4] Top 10 des compteurs par consommation moyenne :")

for meter, average in top10:
    print(f"{meter} : {average:.4f} kWh")

print("\n[5] Analyse terminée.")

spark.stop()
print("[6] Spark arrêté correctement.")
