"""
Etape 9 - Ecriture des resultats Spark dans Cassandra
Objectif : utiliser le connecteur Spark-Cassandra pour ecrire nos 3 indicateurs
calcules a l'etape 6 dans les tables Cassandra creees a l'etape 8.

IMPORTANT : ce script ne se lance PAS avec "python 04_write_cassandra.py"
mais avec spark-submit (voir commande en bas de ce fichier).
"""

import os

os.environ["HADOOP_HOME"] = "C:\\hadoop"
os.environ["PATH"] = os.environ["HADOOP_HOME"] + "\\bin;" + os.environ["PATH"]

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("EcritureCassandra") \
    .master("local[*]") \
    .config("spark.driver.memory", "2g") \
    .config("spark.sql.shuffle.partitions", "8") \
    .config("spark.cassandra.connection.host", "127.0.0.1") \
    .config("spark.cassandra.connection.port", "9042") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")


def ecrire_dans_cassandra(df, table, mapping_colonnes):
    df_renomme = df
    for col_spark, col_cassandra in mapping_colonnes.items():
        df_renomme = df_renomme.withColumnRenamed(col_spark, col_cassandra)

    df_renomme.write \
        .format("org.apache.spark.sql.cassandra") \
        .mode("append") \
        .options(table=table, keyspace="vols") \
        .save()

    print(f"OK - Donnees ecrites dans la table Cassandra '{table}'")


indic_compagnie = spark.read.parquet("indic_compagnie.parquet")
ecrire_dans_cassandra(
    indic_compagnie,
    table="retard_par_compagnie",
    mapping_colonnes={
        "UniqueCarrier": "compagnie",
        "NbVols": "nb_vols",
        "TauxRetardPct": "taux_retard_pct",
        "RetardMoyenMinutes": "retard_moyen_min"
    }
)

indic_aeroport = spark.read.parquet("indic_aeroport.parquet")
ecrire_dans_cassandra(
    indic_aeroport,
    table="retard_par_aeroport",
    mapping_colonnes={
        "Origin": "aeroport",
        "NbVols": "nb_vols",
        "TauxRetardPct": "taux_retard_pct",
        "RetardMoyenMinutes": "retard_moyen_min"
    }
)

indic_jour = spark.read.parquet("indic_jour.parquet")
ecrire_dans_cassandra(
    indic_jour,
    table="retard_par_jour",
    mapping_colonnes={
        "DayOfWeek": "jour_semaine",
        "NbVols": "nb_vols",
        "TauxRetardPct": "taux_retard_pct",
        "RetardMoyenMinutes": "retard_moyen_min"
    }
)

print("\nTous les indicateurs ont ete ecrits dans Cassandra avec succes.")

spark.stop()

# Pour lancer ce script, utiliser spark-submit avec le connecteur Cassandra :
#
# spark-submit --packages com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 04_write_cassandra.py