
import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession

# 1. Initialisation de Spark
spark = (
    SparkSession.builder
    .appName("SmartGrid-RDD")
    .master("local[2]")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)

sc = spark.sparkContext

# 2. Mesures électriques (en kWh)
consumption = [0.263, 0.269, 0.450, 0.520, 0.310,
               0.750, 1.200, 0.180, 0.950, 0.600]

# 3. Création du RDD
rdd = sc.parallelize(consumption, 2)

print("\n--- RDD SMARTGRID ---")

# 4. Afficher les données
print("Mesures :", rdd.collect())

# 5. Nombre de mesures
print("Nombre de mesures :", rdd.count())

# 6. Nombre de partitions
print("Nombre de partitions :", rdd.getNumPartitions())

# 7. Filtrer les consommations supérieures à 0.5 kWh
high_consumption = rdd.filter(lambda x: x > 0.5)

print("Consommations > 0.5 :", high_consumption.collect())

# 8. Calculer la consommation totale
total = rdd.reduce(lambda a, b: a + b)

print("Consommation totale :", round(total, 3), "kWh")

spark.stop()
print("\nSpark arrêté correctement.")
