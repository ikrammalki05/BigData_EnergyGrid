
import os
import sys

# Utiliser exactement le Python de l'environnement virtuel
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession

print("[1] Initialisation de Spark...", flush=True)
print("Python utilise :", sys.executable, flush=True)

spark = (
    SparkSession.builder
    .appName("SmartGrid-BigData")
    .master("local[2]")
    .config("spark.ui.enabled", "false")
    .config("spark.pyspark.python", sys.executable)
    .config("spark.pyspark.driver.python", sys.executable)
    .getOrCreate()
)

print("[2] Spark démarré !", flush=True)
print("Version :", spark.version, flush=True)

data = [
    ("T1", 0.263),
    ("T1", 0.269),
    ("T2", 0.450),
    ("T2", 0.520),
    ("T3", 0.310)
]

columns = ["series_name", "consumption"]

df = spark.createDataFrame(data, columns)

print("[3] Affichage du DataFrame :", flush=True)
df.show()

print("[4] Nombre de mesures :", df.count(), flush=True)

spark.stop()

print("[5] Spark arrêté correctement.", flush=True)
