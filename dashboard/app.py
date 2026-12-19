"""Tableau de bord conformite SahlPay : demonstration de soutenance.

Lit les couches Gold du lac (MinIO) et l'etat de Kafka en direct.
Mode secours : SAHLPAY_STORE=local lit un instantane copie dans demo_snapshot/.
"""
import os
import time
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

st.set_page_config(page_title="SahlPay - Conformité", layout="wide")

STORE = os.getenv("SAHLPAY_STORE", "s3")                    # "s3" (MinIO) ou "local" (secours)
LOCAL_ROOT = os.getenv("SAHLPAY_LOCAL_ROOT", "demo_snapshot")
BUCKET = os.getenv("SAHLPAY_BUCKET", "lake")
S3_ENDPOINT = os.getenv("SAHLPAY_S3_ENDPOINT", "localhost:9000")
S3_KEY = os.getenv("SAHLPAY_S3_KEY", "sahlpay")
S3_SECRET = os.getenv("SAHLPAY_S3_SECRET", "sahlpay123")
KAFKA = os.getenv("SAHLPAY_KAFKA", "localhost:9092")
TOPIC = os.getenv("SAHLPAY_TOPIC", "transactions")
REFRESH = int(os.getenv("SAHLPAY_REFRESH", "10"))           # secondes


# ----------------------------------------------------------------- acces aux donnees
def _s3fs():
    import pyarrow.fs as pafs
    return pafs.S3FileSystem(access_key=S3_KEY, secret_key=S3_SECRET,
                             endpoint_override=S3_ENDPOINT, scheme="http", region="us-east-1")


@st.cache_data(ttl=REFRESH, show_spinner=False)
def read_parquet(rel, columns=None):
    import pyarrow.parquet as pq
    if STORE == "local":
        table = pq.read_table(str(Path(LOCAL_ROOT) / rel), columns=columns, partitioning="hive")
    else:
        table = pq.read_table(f"{BUCKET}/{rel}", filesystem=_s3fs(), columns=columns, partitioning="hive")
    df = table.to_pandas()
    for col in df.select_dtypes("category").columns:        # colonnes de partition (city=, anomaly_type=...)
        df[col] = df[col].astype(str)
    return df


def _delta_table(rel):
    from deltalake import DeltaTable
    if STORE == "local":
        return DeltaTable(str(Path(LOCAL_ROOT) / rel))
    return DeltaTable(f"s3://{BUCKET}/{rel}", storage_options={
        "AWS_ACCESS_KEY_ID": S3_KEY, "AWS_SECRET_ACCESS_KEY": S3_SECRET,
        "AWS_ENDPOINT_URL": f"http://{S3_ENDPOINT}", "AWS_REGION": "us-east-1",
        "AWS_ALLOW_HTTP": "true"})


@st.cache_data(ttl=REFRESH, show_spinner=False)
def read_delta(rel):
    dt = _delta_table(rel)
    return dt.to_pyarrow_table().to_pandas(), dt.version()


@st.cache_data(ttl=REFRESH, show_spinner=False)
def delta_history(rel, limit=8):
    rows = _delta_table(rel).history(limit)
    df = pd.DataFrame(rows)
    keep = [c for c in ["version", "timestamp", "operation"] if c in df.columns]
    df = df[keep].copy()
    if "timestamp" in df.columns:
        df["timestamp"] = pd.to_datetime(df["timestamp"], unit="ms", errors="coerce")
    return df


@st.cache_resource(show_spinner=False)
def _kafka_consumer():
    from kafka import KafkaConsumer
    return KafkaConsumer(bootstrap_servers=KAFKA, group_id=None, enable_auto_commit=False,
                         request_timeout_ms=20000)


def kafka_end_offsets():
    import socket
    from kafka import TopicPartition
    host, _, port = KAFKA.partition(":")
    socket.create_connection((host, int(port or 9092)), timeout=2).close()   # echoue vite si Kafka est arrete
    consumer = _kafka_consumer()
    parts = consumer.partitions_for_topic(TOPIC) or set()
    tps = [TopicPartition(TOPIC, p) for p in sorted(parts)]
    return {tp.partition: off for tp, off in consumer.end_offsets(tps).items()}


def safe(fn, *args, what="données"):
    """Appelle fn ; en cas d'erreur, affiche un message clair au lieu de planter la page."""
    try:
        return fn(*args)
    except Exception as exc:                                  # noqa: BLE001
        st.info(f"{what} : indisponible pour l'instant ({type(exc).__name__}). Le pipeline est-il lancé ?")
        return None


# ----------------------------------------------------------------- en-tete
st.title("SahlPay : tableau de bord conformité")
mode = "MinIO (direct)" if STORE == "s3" else f"instantané local ({LOCAL_ROOT})"
st.caption(f"Source : {mode} · rafraîchissement toutes les {REFRESH} s · "
           "Les indicateurs signalent des structures inhabituelles, pas des fraudes avérées.")

tab_live, tab_kpi, tab_rej, tab_ses, tab_graph, tab_once = st.tabs(
    ["En direct", "KPI par ville", "Taux de rejet", "Sessions d'appareils",
     "Graphe et anomalies", "Exactly-once"])


# ----------------------------------------------------------------- 1. en direct
@st.fragment(run_every=REFRESH)
def live_overview():
    c1, c2, c3, c4 = st.columns(4)
    if STORE == "s3":
        offs = safe(kafka_end_offsets, what="Kafka")
        if offs:
            total, now = sum(offs.values()), time.time()
            prev = st.session_state.get("kafka_prev")
            rate = (total - prev[1]) / (now - prev[0]) if prev and now - prev[0] > 0.5 else 0.0
            st.session_state["kafka_prev"] = (now, total)
            c1.metric("Messages Kafka (total)", f"{total:,}".replace(",", " "))
            c2.metric("Débit entrant (msg/s)", f"{max(rate, 0):.1f}")
    else:
        c1.metric("Kafka", "mode secours")
    res = safe(read_delta, "gold/kpi_city_10min", what="Table Gold")
    if res is not None:
        kpi, version = res
        if len(kpi):
            last = kpi["window_start"].max()
            w = kpi[kpi["window_start"] == last]
            c3.metric("Paiements validés (dernière fenêtre)", f"{int(w['nb_tx'].sum()):,}".replace(",", " "))
            c4.metric("Montant (MAD, dernière fenêtre)", f"{w['total_mad'].sum():,.0f}".replace(",", " "))
            st.caption(f"Table Delta Gold `kpi_city_10min` · version {version} · "
                       f"dernière fenêtre {last:%Y-%m-%d %H:%M} UTC")
            fig = px.bar(w.sort_values("nb_tx", ascending=False), x="city", y="nb_tx",
                         labels={"city": "Ville", "nb_tx": "Paiements validés"},
                         title="Paiements validés par ville (dernière fenêtre de 10 min)")
            st.plotly_chart(fig)
            with st.expander("Historique de la table Delta (DESCRIBE HISTORY)"):
                hist = safe(delta_history, "gold/kpi_city_10min", what="Historique Delta")
                if hist is not None:
                    st.dataframe(hist)
        else:
            st.info("La table Gold est encore vide : attendez le premier micro-batch.")


with tab_live:
    live_overview()


# ----------------------------------------------------------------- 2. KPI par ville
@st.fragment(run_every=REFRESH)
def kpi_page():
    res = safe(read_delta, "gold/kpi_city_10min", what="Table Gold")
    if res is None or res[0].empty:
        return
    kpi, _ = res
    windows = sorted(kpi["window_start"].unique())
    pick = st.selectbox("Fenêtre de 10 minutes", windows[::-1],
                        format_func=lambda t: pd.Timestamp(t).strftime("%d/%m %H:%M"), key="kpi_window")
    w = kpi[kpi["window_start"] == pick].sort_values("total_mad", ascending=False)
    left, right = st.columns(2)
    left.plotly_chart(px.bar(w, x="city", y="total_mad", title="Montant encaissé (MAD)",
                             labels={"city": "Ville", "total_mad": "MAD"}))
    right.plotly_chart(px.bar(w, x="city", y="nb_tx", title="Paiements validés",
                              labels={"city": "Ville", "nb_tx": "Paiements"}))
    st.plotly_chart(px.line(kpi.sort_values("window_start"), x="window_start", y="total_mad", color="city",
                            title="Évolution du montant par fenêtre", labels={"window_start": "Fenêtre"}))
    st.dataframe(w[["city", "window_start", "window_end", "nb_events", "nb_tx", "total_mad"]])


with tab_kpi:
    kpi_page()


# ----------------------------------------------------------------- 3. taux de rejet
@st.fragment(run_every=REFRESH)
def rejection_page():
    res = safe(read_delta, "gold/rejection_rate_sliding", what="Table du taux de rejet")
    if res is None or res[0].empty:
        return
    rej, _ = res
    cities = sorted(rej["city"].unique())
    chosen = st.multiselect("Villes", cities, default=cities[:4], key="rej_cities")
    d = rej[rej["city"].isin(chosen)].sort_values("window_start")
    metric = st.radio("Définition", ["rejection_rate", "rejection_rate_decided"], horizontal=True,
                      format_func=lambda m: "REJECTED / tous les événements (sujet)"
                      if m == "rejection_rate" else "REJECTED / décisions finales", key="rej_metric")
    st.plotly_chart(px.line(d, x="window_start", y=metric, color="city",
                            title="Taux de rejet, fenêtre de 10 min glissant toutes les 5 min",
                            labels={"window_start": "Fenêtre", metric: "Taux"}))
    st.dataframe(d.tail(20))


with tab_rej:
    rejection_page()


# ----------------------------------------------------------------- 4. sessions
@st.fragment(run_every=REFRESH)
def sessions_page():
    res = safe(read_delta, "gold/device_sessions", what="Table des sessions")
    if res is None:
        return
    ses, _ = res
    if ses.empty:
        st.info("Aucune session fermée pour l'instant : elles sont écrites 5 min après l'inactivité d'un appareil.")
        return
    a, b, c = st.columns(3)
    a.metric("Sessions fermées", f"{len(ses):,}".replace(",", " "))
    b.metric("Durée médiane (s)", f"{ses['duration_s'].median():.0f}")
    c.metric("Plus longue session (s)", f"{ses['duration_s'].max():.0f}")
    st.plotly_chart(px.scatter(ses, x="duration_s", y="nb_tx", hover_data=["device_id"],
                               title="Sessions par appareil : durée et nombre de transactions",
                               labels={"duration_s": "Durée (s)", "nb_tx": "Transactions"}))
    st.dataframe(ses.sort_values("duration_s", ascending=False).head(20))


with tab_ses:
    sessions_page()


# ----------------------------------------------------------------- 5. graphe et anomalies
def draw_subgraph(sub, vtype, title, circle=False):
    import matplotlib.pyplot as plt
    import networkx as nx
    import numpy as np
    node_color = {"wallet": "#7F77DD", "device": "#1D9E75", "merchant": "#D85A30"}
    edge_color = {"USES_DEVICE": "#1D9E75", "PAYS": "#D85A30", "TRANSFERS_TO": "#534AB7"}
    g = nx.DiGraph()
    for r in sub.itertuples():
        g.add_edge(r.src, r.dst, rel=r.relationship, nb=int(r.nb_tx))
    pos = nx.circular_layout(g) if circle else nx.spring_layout(g, seed=7, k=1.2)
    fig, ax = plt.subplots(figsize=(8, 5.5))
    nx.draw_networkx_nodes(g, pos, ax=ax, node_size=800,
                           node_color=[node_color.get(vtype.get(n, "wallet"), "#888") for n in g.nodes()])
    nx.draw_networkx_edges(g, pos, ax=ax, arrows=True, arrowsize=14, node_size=800,
                           width=[0.8 + np.log1p(d["nb"]) for _, _, d in g.edges(data=True)],
                           edge_color=[edge_color[d["rel"]] for _, _, d in g.edges(data=True)],
                           connectionstyle="arc3,rad=0.12")
    nx.draw_networkx_labels(g, pos, ax=ax, font_size=7)
    nx.draw_networkx_edge_labels(g, pos, ax=ax, font_size=7,
                                 edge_labels={(u, v): d["nb"] for u, v, d in g.edges(data=True)})
    ax.set_title(title)
    ax.axis("off")
    return fig


def subgraph_for(row, edges):
    members = list(row["members"])
    t = row["anomaly_type"]
    if t == "appareil_partage":
        return edges[(edges.relationship == "USES_DEVICE") & edges.src.isin(members)], False
    if t == "compte_collecteur":
        return edges[(edges.relationship == "TRANSFERS_TO") & (edges.dst == row["entity_id"])], False
    if t == "transferts_circulaires":
        return edges[(edges.relationship == "TRANSFERS_TO") & edges.src.isin(members) & edges.dst.isin(members)], True
    return edges[(edges.relationship == "TRANSFERS_TO") & (edges.nb_tx >= 2)
                 & edges.src.isin(members) & edges.dst.isin(members)], False


def graph_page():
    anomalies = safe(read_parquet, "gold/graph_analysis/anomalies", what="Anomalies du graphe")
    metrics = safe(read_parquet, "gold/graph_analysis/metrics", what="Métriques du graphe")
    if metrics is not None and len(metrics):
        m = dict(zip(metrics["metric"], metrics["value"]))
        labels = [("sommets_wallet", "Comptes"), ("sommets_device", "Appareils"), ("sommets_merchant", "Commerçants"),
                  ("aretes", "Relations"), ("appareils_partages", "Appareils partagés"),
                  ("comptes_collecteurs", "Comptes collecteurs"), ("cycles", "Cycles de transferts"),
                  ("composantes_suspectes", "Composantes suspectes"), ("pct_comptes_signales", "Comptes signalés (%)")]
        cols = st.columns(len(labels))
        for col, (key, label) in zip(cols, labels):
            if key in m:
                col.metric(label, f"{m[key]:,.1f}".rstrip("0").rstrip(".").replace(",", " "))
    if anomalies is None or anomalies.empty:
        return
    st.subheader("Liste motivée des cas inhabituels")
    st.dataframe(anomalies[["anomaly_type", "entity_id", "score", "threshold", "nb_members", "motif"]]
                 .sort_values(["anomaly_type", "score"], ascending=[True, False]))
    ids = (anomalies["anomaly_type"] + " : " + anomalies["entity_id"].astype(str)).tolist()
    pick = st.selectbox("Visualiser un cas", ids, key="anomaly_pick")
    row = anomalies.iloc[ids.index(pick)]
    edges = safe(read_parquet, "gold/graph_input/edges", what="Arêtes du graphe")
    vertices = safe(read_parquet, "gold/graph_input/vertices", what="Sommets du graphe")
    if edges is not None and vertices is not None:
        sub, circle = subgraph_for(row, edges)
        vtype = dict(zip(vertices["id"], vertices["type"]))
        if sub.empty:
            st.info("Aucune arête à afficher pour ce cas.")
        else:
            st.pyplot(draw_subgraph(sub, vtype, f"{row['anomaly_type']} : {row['entity_id']}", circle))
        st.caption(str(row["motif"]))

    st.subheader("Comparaison GraphX / GraphFrames")
    tg = safe(read_parquet, "gold/graph_analysis/_graphframes/timings", what="Temps GraphFrames")
    tx = safe(read_parquet, "gold/graph_analysis/_graphx/timings", what="Temps GraphX")
    if tg is not None and tx is not None:
        t = (tg.rename(columns={"seconds": "GraphFrames (s)"})
             .merge(tx.rename(columns={"seconds": "GraphX (s)"}), on="operation", how="outer"))
        st.dataframe(t.round(2))
    dg = safe(read_parquet, "gold/graph_analysis/_graphframes/degrees", what="Degrés GraphFrames")
    dx = safe(read_parquet, "gold/graph_analysis/_graphx/degrees", what="Degrés GraphX")
    if dg is not None and dx is not None:
        j = dg.merge(dx, on="id", how="outer")
        diff = int(((j.gf_in != j.gx_in) | (j.gf_out != j.gx_out) | (j.gf_degree != j.gx_degree)).sum())
        st.metric("Écarts de degrés entre GraphX et GraphFrames", diff)


with tab_graph:
    graph_page()


# ----------------------------------------------------------------- 6. exactly-once
@st.fragment(run_every=REFRESH)
def once_page():
    mon = safe(read_parquet, "gold/monitor/exactly_once", what="Suivi exactly-once")
    if mon is None or mon.empty:
        st.info("Le suivi est écrit toutes les 30 s par le script du pipeline.")
        return
    mon = mon.sort_values("ts")
    last = mon.iloc[-1]
    a, b, c, d = st.columns(4)
    a.metric("Messages Kafka (avec doublons)", f"{int(last.kafka_total):,}".replace(",", " "))
    b.metric("Lignes Silver", f"{int(last.silver_rows):,}".replace(",", " "))
    c.metric("Doublons éliminés", f"{int(last.kafka_total - last.silver_rows):,}".replace(",", " "))
    d.metric("Doublons dans Silver", int(last.silver_duplicates))
    st.caption(f"Dernière mesure : {pd.Timestamp(last.ts):%H:%M:%S} UTC. Un écart temporaire entre Kafka et "
               "Silver correspond au retard du pipeline ; après l'arrêt, le redémarrage ou un rattrapage, "
               "'Doublons dans Silver' doit rester à 0 et Silver doit rejoindre le nombre de couples distincts.")
    long = mon.melt(id_vars="ts", value_vars=["kafka_total", "silver_rows", "silver_distinct"],
                    var_name="mesure", value_name="lignes")
    st.plotly_chart(px.line(long, x="ts", y="lignes", color="mesure",
                            title="Kafka et Silver au cours du temps (le trou est l'arrêt du pipeline)"))


with tab_once:
    once_page()
