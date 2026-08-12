"""
Etape 10 (BONUS) - Tableau de bord de visualisation avec Streamlit
Objectif : afficher les 3 indicateurs calcules a l'etape 6 dans une
interface web interactive, en lisant directement depuis Cassandra.

Dependances :
    pip install streamlit pandas cassandra-driver plotly pyarrow

Lancement (depuis le dossier du projet, Cassandra doit tourner) :
    streamlit run 05_dashboard.py

Si Cassandra n'est pas accessible (docker compose non demarre), le
dashboard bascule automatiquement sur les fichiers Parquet generes par
03_indicators.py (indic_compagnie.parquet, indic_aeroport.parquet,
indic_jour.parquet), pour ne jamais planter en demo.
"""

import pandas as pd
import plotly.express as px
import streamlit as st

CASSANDRA_HOST = "127.0.0.1"
CASSANDRA_PORT = 9042
KEYSPACE = "vols"

JOURS_FR = {
    1: "Lundi", 2: "Mardi", 3: "Mercredi", 4: "Jeudi",
    5: "Vendredi", 6: "Samedi", 7: "Dimanche",
}

st.set_page_config(
    page_title="Retards de vols - Tableau de bord",
    page_icon="✈️",
    layout="wide",
)


# ---------------------------------------------------------------------
# Chargement des donnees : Cassandra en priorite, Parquet en secours
# ---------------------------------------------------------------------
@st.cache_data(ttl=300, show_spinner=False)
def charger_table(table, colonnes_renommage, parquet_fallback):
    """Lit une table d'indicateurs depuis Cassandra, ou depuis le
    Parquet correspondant si la connexion echoue."""
    try:
        from cassandra.cluster import Cluster

        cluster = Cluster([CASSANDRA_HOST], port=CASSANDRA_PORT)
        session = cluster.connect(KEYSPACE)
        rows = session.execute(f"SELECT * FROM {table}")
        df = pd.DataFrame(list(rows))
        cluster.shutdown()
        source = "Cassandra (live)"
    except Exception:
        df = pd.read_parquet(parquet_fallback)
        df = df.rename(columns=colonnes_renommage)
        source = f"Parquet local ({parquet_fallback}) — Cassandra indisponible"

    return df, source


df_compagnie, src_compagnie = charger_table(
    "retard_par_compagnie",
    {"UniqueCarrier": "compagnie", "NbVols": "nb_vols",
     "TauxRetardPct": "taux_retard_pct", "RetardMoyenMinutes": "retard_moyen_min"},
    "indic_compagnie.parquet",
)
df_aeroport, src_aeroport = charger_table(
    "retard_par_aeroport",
    {"Origin": "aeroport", "NbVols": "nb_vols",
     "TauxRetardPct": "taux_retard_pct", "RetardMoyenMinutes": "retard_moyen_min"},
    "indic_aeroport.parquet",
)
df_jour, src_jour = charger_table(
    "retard_par_jour",
    {"DayOfWeek": "jour_semaine", "NbVols": "nb_vols",
     "TauxRetardPct": "taux_retard_pct", "RetardMoyenMinutes": "retard_moyen_min"},
    "indic_jour.parquet",
)
df_jour["jour_nom"] = df_jour["jour_semaine"].map(JOURS_FR)
df_jour = df_jour.sort_values("jour_semaine")


# ---------------------------------------------------------------------
# En-tete + indicateurs cles (KPI)
# ---------------------------------------------------------------------
st.title("✈️ Tableau de bord — Retards de vols")
st.caption("Sujet B — Airline Delay Causes (2008) · Spark → Cassandra → Streamlit")

total_vols = int(df_compagnie["nb_vols"].sum())
taux_moyen = (df_compagnie["taux_retard_pct"] * df_compagnie["nb_vols"]).sum() / total_vols
pire_compagnie = df_compagnie.loc[df_compagnie["taux_retard_pct"].idxmax()]
meilleur_jour = df_jour.loc[df_jour["taux_retard_pct"].idxmin()]

c1, c2, c3, c4 = st.columns(4)
c1.metric("Vols analysés", f"{total_vols:,}".replace(",", " "))
c2.metric("Taux de retard moyen", f"{taux_moyen:.1f} %")
c3.metric("Compagnie la plus en retard", pire_compagnie["compagnie"],
          f"{pire_compagnie['taux_retard_pct']:.1f} %")
c4.metric("Jour le plus calme", meilleur_jour["jour_nom"],
          f"{meilleur_jour['taux_retard_pct']:.1f} %")

st.divider()

# ---------------------------------------------------------------------
# Onglets par indicateur
# ---------------------------------------------------------------------
tab1, tab2, tab3 = st.tabs(["🏢 Par compagnie", "🛫Par aéroport", "📅Par jour"])

with tab1:
    st.caption(f"Source : {src_compagnie}")
    min_vols = st.slider("Nombre minimum de vols", 0,
                          int(df_compagnie["nb_vols"].max()), 0, key="min_c")
    d = df_compagnie[df_compagnie["nb_vols"] >= min_vols].sort_values(
        "taux_retard_pct", ascending=False)

    fig = px.bar(
        d, x="compagnie", y="taux_retard_pct",
        color="taux_retard_pct", color_continuous_scale="Teal",
        labels={"compagnie": "Compagnie", "taux_retard_pct": "Taux de retard (%)"},
        title="Taux de retard par compagnie aérienne",
    )
    fig.update_layout(coloraxis_showscale=False)
    st.plotly_chart(fig, use_container_width=True)
    st.dataframe(d, use_container_width=True, hide_index=True)

with tab2:
    st.caption(f"Source : {src_aeroport}  ·  (déjà filtré ≥ 100 vols dans 03_indicators.py)")
    top_n = st.slider("Top N aéroports (par taux de retard)", 5, 30, 15, key="top_a")
    d = df_aeroport.sort_values("taux_retard_pct", ascending=False).head(top_n)

    fig = px.bar(
        d.sort_values("taux_retard_pct"), x="taux_retard_pct", y="aeroport",
        orientation="h", color="taux_retard_pct", color_continuous_scale="Sunset",
        labels={"aeroport": "Aéroport", "taux_retard_pct": "Taux de retard (%)"},
        title=f"Top {top_n} aéroports par taux de retard",
    )
    fig.update_layout(coloraxis_showscale=False)
    st.plotly_chart(fig, use_container_width=True)
    st.dataframe(d, use_container_width=True, hide_index=True)

with tab3:
    st.caption(f"Source : {src_jour}")
    fig = px.bar(
        df_jour, x="jour_nom", y="taux_retard_pct",
        color="taux_retard_pct", color_continuous_scale="Blues",
        labels={"jour_nom": "Jour", "taux_retard_pct": "Taux de retard (%)"},
        title="Taux de retard par jour de la semaine",
        category_orders={"jour_nom": list(JOURS_FR.values())},
    )
    fig.update_layout(coloraxis_showscale=False)
    st.plotly_chart(fig, use_container_width=True)
    st.dataframe(
        df_jour[["jour_nom", "nb_vols", "taux_retard_pct", "retard_moyen_min"]],
        use_container_width=True, hide_index=True,
    )

st.divider()
st.caption(
    "Seuil de retard retenu : ArrDelay > 0 minute. "
    "Piste d'amélioration : comparer avec le seuil officiel DOT (15 minutes)."
)
