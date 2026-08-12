"""
Etape 6 - Calcul des indicateurs avec PySpark
Objectif : calculer au moins 3 indicateurs sur les retards de vols.
Un vol est considere en retard si ArrDelay > 0 (retard a l'arrivee, en minutes).
"""

import os

os.environ["HADOOP_HOME"] = "C:\\hadoop"
os.environ["PATH"] = os.environ["HADOOP_HOME"] + "\\bin;" + os.environ["PATH"]

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, count, avg, round as spark_round

spark = SparkSession.builder \
    .appName("IndicateursVols") \
    .master("local[*]") \
    .config("spark.driver.memory", "2g") \
    .config("spark.sql.shuffle.partitions", "8") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

df = spark.read.parquet("data_clean.parquet")

# Colonne "EnRetard" : 1 si le vol a un retard a l'arrivee strictement positif, 0 sinon
df = df.withColumn("EnRetard", when(col("ArrDelay") > 0, 1).otherwise(0))

print("=" * 70)
print("INDICATEUR 1 - Taux de retard par compagnie aerienne")
print("=" * 70)

indic_compagnie = df.groupBy("UniqueCarrier") \
    .agg(
        count("*").alias("NbVols"),
        spark_round(avg("EnRetard") * 100, 2).alias("TauxRetardPct"),
        spark_round(avg("ArrDelay"), 2).alias("RetardMoyenMinutes")
    ) \
    .orderBy(col("TauxRetardPct").desc())

indic_compagnie.show(30)

print("=" * 70)
print("INDICATEUR 2 - Taux de retard par aeroport de depart (Origin)")
print("=" * 70)

indic_aeroport = df.groupBy("Origin") \
    .agg(
        count("*").alias("NbVols"),
        spark_round(avg("EnRetard") * 100, 2).alias("TauxRetardPct"),
        spark_round(avg("ArrDelay"), 2).alias("RetardMoyenMinutes")
    ) \
    .filter(col("NbVols") >= 100) \
    .orderBy(col("TauxRetardPct").desc())

print("Top 15 aeroports avec le plus fort taux de retard (min. 100 vols) :")
indic_aeroport.show(15)

print("=" * 70)
print("INDICATEUR 3 - Taux de retard par jour de la semaine")
print("=" * 70)
print("(1=Lundi, 2=Mardi, 3=Mercredi, 4=Jeudi, 5=Vendredi, 6=Samedi, 7=Dimanche)")

indic_jour = df.groupBy("DayOfWeek") \
    .agg(
        count("*").alias("NbVols"),
        spark_round(avg("EnRetard") * 100, 2).alias("TauxRetardPct"),
        spark_round(avg("ArrDelay"), 2).alias("RetardMoyenMinutes")
    ) \
    .orderBy("DayOfWeek")

indic_jour.show(7)

indic_compagnie.write.mode("overwrite").parquet("indic_compagnie.parquet")
indic_aeroport.write.mode("overwrite").parquet("indic_aeroport.parquet")
indic_jour.write.mode("overwrite").parquet("indic_jour.parquet")

print("\nLes 3 indicateurs ont ete sauvegardes en Parquet, prets pour l'ecriture dans Cassandra.")

spark.stop()