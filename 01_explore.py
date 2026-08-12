"""
Exploration des donnees avec PySpark
Objectif : charger le CSV et comprendre sa structure avant de le nettoyer.
"""

from pyspark.sql import SparkSession

# Creation de la session Spark (point d'entree obligatoire pour tout script PySpark)
spark = SparkSession.builder \
    .appName("ExplorationVols") \
    .master("local[*]") \
    .getOrCreate()

# Reduit le bruit des logs Spark dans la console (on garde juste les erreurs)
spark.sparkContext.setLogLevel("ERROR")

# Lecture du CSV
# header=True -> la premiere ligne contient les noms de colonnes
# inferSchema=True -> Spark devine automatiquement les types (int, string, double...)
df = spark.read.csv("DelayedFlights.csv", header=True, inferSchema=True)

print("=" * 60)
print(f"Nombre de lignes : {df.count()}")
print(f"Nombre de colonnes : {len(df.columns)}")
print("=" * 60)

print("\n--- Colonnes et types ---")
df.printSchema()

print("\n--- Apercu des 10 premieres lignes ---")
df.show(10)

print("\n--- Statistiques descriptives sur quelques colonnes numeriques ---")
# On adapte cette liste une fois qu'on a vu les vrais noms de colonnes ci-dessus
df.describe().show()

spark.stop()