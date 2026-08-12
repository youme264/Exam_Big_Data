"""
Nettoyage des donnees avec PySpark
Objectif : obtenir un DataFrame propre et fiable pour calculer nos indicateurs.
"""
import os

# Definit HADOOP_HOME directement ici, pour eviter les soucis de variables
# d'environnement Windows qui ne sont pas toujours bien propagees au terminal
os.environ["HADOOP_HOME"] = "C:\\hadoop"
os.environ["PATH"] = os.environ["HADOOP_HOME"] + "\\bin;" + os.environ["PATH"]

from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("NettoyageVols") \
    .master("local[*]") \
    .config("spark.driver.memory", "2g") \
    .config("spark.sql.shuffle.partitions", "8") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

df = spark.read.csv("DelayedFlights.csv", header=True, inferSchema=True)

nb_avant = df.count()
print(f"Nombre de lignes avant nettoyage : {nb_avant}")

# 1. Retirer les vols annules et detournes
# Un vol annule/detourne n'a pas de retard "reel" exploitable pour nos indicateurs
df_clean = df.filter((col("Cancelled") == 0) & (col("Diverted") == 0))

nb_apres_filtre = df_clean.count()
print(f"Apres retrait vols annules/detournes : {nb_apres_filtre} "
      f"({nb_avant - nb_apres_filtre} lignes retirees)")

# 2. Retirer les lignes ou ArrDelay est NULL
# (ce sont des vols sans donnee de retard exploitable, rares mais on les enleve)
df_clean = df_clean.filter(col("ArrDelay").isNotNull())

nb_apres_null = df_clean.count()
print(f"Apres retrait ArrDelay null : {nb_apres_null} "
      f"({nb_apres_filtre - nb_apres_null} lignes retirees)")

# 3. Remplacer les NULL des colonnes de detail de retard par 0
# Un NULL ici signifie "ce type de retard ne s'applique pas", pas une donnee manquante
colonnes_delay_detail = ["CarrierDelay", "WeatherDelay", "NASDelay",
                          "SecurityDelay", "LateAircraftDelay"]
df_clean = df_clean.fillna(0, subset=colonnes_delay_detail)

# 4. Verifier les doublons (sur toutes les colonnes)
nb_avant_dedup = df_clean.count()
df_clean = df_clean.dropDuplicates()
nb_apres_dedup = df_clean.count()
print(f"Doublons retires : {nb_avant_dedup - nb_apres_dedup}")

# 5. Selectionner uniquement les colonnes utiles pour la suite
df_final = df_clean.select(
    "Year", "Month", "DayofMonth", "DayOfWeek",
    "UniqueCarrier", "Origin", "Dest",
    "ArrDelay", "DepDelay", "Distance",
    "CarrierDelay", "WeatherDelay", "NASDelay",
    "SecurityDelay", "LateAircraftDelay"
)

print(f"\nNombre final de lignes propres : {df_final.count()}")
print(f"Nombre final de colonnes : {len(df_final.columns)}")

print("\n--- Apercu du dataset nettoye ---")
df_final.show(10)

# On sauvegarde le resultat nettoye au format Parquet
# (plus efficace que le CSV pour les traitements Spark suivants : compresse, type, rapide a relire)
df_final.write.mode("overwrite").parquet("data_clean.parquet")
print("\nDonnees nettoyees sauvegardees dans data_clean.parquet")

spark.stop()