-- Etape 7-8 : Modelisation du schema Cassandra
-- Principe : en Cassandra, on modelise selon les requetes qu'on veut faire,
-- pas selon la structure "logique" des donnees comme en SQL.
-- Chaque indicateur a sa propre table, partitionnee sur la cle utilisee pour l'interroger.

CREATE KEYSPACE IF NOT EXISTS vols
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

USE vols;

-- Table 1 : taux de retard par compagnie aerienne
CREATE TABLE IF NOT EXISTS retard_par_compagnie (
    compagnie       TEXT PRIMARY KEY,
    nb_vols         INT,
    taux_retard_pct DOUBLE,
    retard_moyen_min DOUBLE
);

-- Table 2 : taux de retard par aeroport de depart
CREATE TABLE IF NOT EXISTS retard_par_aeroport (
    aeroport        TEXT PRIMARY KEY,
    nb_vols         INT,
    taux_retard_pct DOUBLE,
    retard_moyen_min DOUBLE
);

-- Table 3 : taux de retard par jour de la semaine
CREATE TABLE IF NOT EXISTS retard_par_jour (
    jour_semaine    INT PRIMARY KEY,
    nb_vols         INT,
    taux_retard_pct DOUBLE,
    retard_moyen_min DOUBLE
);