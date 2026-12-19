#!/usr/bin/env python3
"""verify_project.py : audit automatique du projet SahlPay (Jalons 1 et 2).

Usage (depuis la racine du depot, venv actif, cluster Docker demarre) :
    pip install minio kafka-python
    python tools\\verify_project.py            # [--root CHEMIN] [--no-services]
Code de sortie : 0 si tous les controles obligatoires passent, 1 sinon.
"""
import argparse
import glob
import json
import re
import subprocess
import sys
import urllib.request
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument("--root", default=str(Path(__file__).resolve().parent.parent))
parser.add_argument("--no-services", action="store_true", help="ne teste que le depot (sans Docker, Kafka, MinIO)")
args = parser.parse_args()
ROOT = Path(args.root)

results = []          # (statut, groupe, controle, detail)


def check(group, name, fn, required=True):
    try:
        ok, detail = fn()
    except Exception as exc:                                  # noqa: BLE001
        ok, detail = False, f"{type(exc).__name__}: {str(exc)[:110]}"
    status = "OK" if ok else ("ECHEC" if required else "AVERT")
    results.append((status, group, name, detail))
    print(f"[{status:5s}] {group:9s} | {name:46s} | {detail}", flush=True)


def run(cmd):
    return subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, timeout=60)


# ------------------------------------------------------------------ 1. depot
def exists(rel):
    return lambda: ((ROOT / rel).exists(), "present" if (ROOT / rel).exists() else "absent")


def has_glob(pattern, minimum=1):
    def _f():
        found = sorted(Path(p).name for p in glob.glob(str(ROOT / pattern)))
        return len(found) >= minimum, f"{len(found)} fichier(s) (minimum {minimum}) : " + (", ".join(found[:3]) or "aucun")
    return _f


for rel in ["docker-compose.yml", ".env", "README.md", "jupyter/Dockerfile", "data/producer.py",
            "data/merchants.json", "notebooks/sahlpay_schemas.py", "notebooks/graphx/GraphXAnalysis.scala"]:
    check("Depot", rel, exists(rel))
for label, pattern in [("Partie 1 (notebook)", "notebooks/partie1*.ipynb"), ("Partie 2 (notebook)", "notebooks/partie2*.ipynb"),
                       ("Partie 3 (notebook)", "notebooks/partie3*.ipynb"), ("Partie 4 (notebook)", "notebooks/partie4*.ipynb"),
                       ("Partie 5 (notebook)", "notebooks/partie5*.ipynb"),
                       ("Partie 6 GraphFrames (notebook)", "notebooks/partie6*graphframes*.ipynb"),
                       ("Partie 6 analyse (notebook)", "notebooks/partie6*analyse*.ipynb")]:
    check("Depot", label, has_glob(pattern))
check("Depot", "Demo : dashboard/app.py", exists("dashboard/app.py"), required=False)
check("Depot", "Demo : notebooks/stream_pipeline.py", exists("notebooks/stream_pipeline.py"), required=False)


def readme_versions():
    txt = (ROOT / "README.md").read_text(encoding="utf-8", errors="ignore")
    need = ["3.5.5", "2.12", "GraphFrames", "Kafka", "Python"]
    missing = [w for w in need if w not in txt]
    return not missing, "manquant : " + ", ".join(missing) if missing else "versions et outils cites"


check("Depot", "README : versions et dependances", readme_versions)


def readme_progress():
    txt = (ROOT / "README.md").read_text(encoding="utf-8", errors="ignore")
    pending = [w for w in ("⏳", "A faire", "À faire") if w in txt]
    return not pending, "tableau d'avancement sans element en attente" if not pending else "le README contient encore : " + ", ".join(pending)


check("Depot", "README : avancement a jour", readme_progress, required=False)


def screenshots():
    nums = set()
    for p in glob.glob(str(ROOT / "screenshots" / "*")):
        m = re.match(r"(\d{2})", Path(p).name)
        if m:
            nums.add(int(m.group(1)))
    missing = [n for n in range(1, 55) if n not in nums]
    return not missing, f"{len(nums)} numeros sur 54" + (f" ; manquants : {missing}" if missing else "")


check("Depot", "Captures numerotees 01 a 54", screenshots, required=False)
check("Depot", "Rapports PDF (Jalon 1 et 2)", has_glob("report/*.pdf", 2), required=False)


def git_clean():
    out = run(["git", "status", "--porcelain"]).stdout.strip()
    return out == "", "arbre propre" if not out else f"{len(out.splitlines())} fichier(s) non commites"


def git_pushed():
    res = run(["git", "rev-list", "--count", "origin/main..HEAD"])
    out = res.stdout.strip()
    if not out:
        return False, "origin/main introuvable (git remote add origin ... puis git push)"
    return out == "0", f"{out} commit(s) non pousses" if out != "0" else "tout est pousse"


def git_tags():
    tags = run(["git", "tag"]).stdout.split()
    missing = [t for t in ("jalon1", "jalon2") if t not in tags]
    return not missing, "tags presents : " + ", ".join(tags) if not missing else f"tag manquant : {missing}"


check("Git", "Arbre de travail propre", git_clean)
check("Git", "Rien a pousser vers origin/main", git_pushed)
check("Git", "Tags jalon1 et jalon2", git_tags)

if args.no_services:
    ok_n = sum(1 for r in results if r[0] == "OK")
    print(f"\nBilan (depot seul) : {ok_n}/{len(results)} OK")
    sys.exit(0 if not any(r[0] == "ECHEC" for r in results) else 1)

# ------------------------------------------------------------------ 2. services
EXPECTED = {"kafka", "minio", "spark-master", "spark-worker-1", "spark-worker-2", "jupyter"}


def compose_services():
    out = run(["docker", "compose", "ps", "--format", "json"]).stdout.strip()
    rows = []
    if out.startswith("["):
        rows = json.loads(out)
    else:
        rows = [json.loads(line) for line in out.splitlines() if line.strip()]
    up = {r.get("Service") for r in rows if r.get("State") == "running"}
    missing = EXPECTED - up
    return not missing, "6 services en marche" if not missing else f"arretes : {sorted(missing)}"


def spark_master():
    with urllib.request.urlopen("http://localhost:8080/json/", timeout=5) as r:
        data = json.load(r)
    return data.get("aliveworkers") == 2, f"workers actifs = {data.get('aliveworkers')}, coeurs = {data.get('cores')}"


def kafka_topic():
    import socket
    from kafka import KafkaConsumer
    socket.create_connection(("localhost", 9092), timeout=3).close()
    c = KafkaConsumer(bootstrap_servers="localhost:9092", request_timeout_ms=20000)
    parts = c.partitions_for_topic("transactions") or set()
    c.close()
    return len(parts) == 3, f"topic transactions : {len(parts)} partition(s)"


check("Services", "Conteneurs Docker Compose", compose_services)
check("Services", "Spark Master : 2 Workers ALIVE", spark_master)
check("Services", "Kafka : topic transactions, 3 partitions", kafka_topic)

# ------------------------------------------------------------------ 3. lac MinIO
try:
    from minio import Minio
    s3 = Minio("localhost:9000", access_key="sahlpay", secret_key="sahlpay123", secure=False)
except Exception as exc:                                      # noqa: BLE001
    s3 = None
    print(f"[ECHEC] Lac       | client MinIO indisponible ({exc}) : pip install minio")
    results.append(("ECHEC", "Lac", "client MinIO", str(exc)))


def objs(prefix):
    return [o for o in s3.list_objects("lake", prefix=prefix, recursive=True)]


def lake_has(prefix, minimum=1, suffix=None):
    def _f():
        found = [o for o in objs(prefix) if (suffix is None or o.object_name.endswith(suffix))]
        size = sum(o.size or 0 for o in found)
        return len(found) >= minimum, f"{len(found)} objet(s), {size / 1024:.0f} Kio"
    return _f


def lake_partitions(prefix, key, minimum):
    def _f():
        vals = {p.split(key + "=")[1].split("/")[0] for p in (o.object_name for o in objs(prefix)) if key + "=" in p}
        return len(vals) >= minimum, f"{len(vals)} valeur(s) de {key}"
    return _f


if s3 is not None:
    L = "Lac"
    check(L, "bronze/history : historique 50 000 evenements", lake_has("bronze/history/", 1, ".jsonl"))
    check(L, "bronze/reference : merchants.json", lake_has("bronze/reference/", 1, ".json"))
    check(L, "bronze/transactions_raw : JSON du flux", lake_has("bronze/transactions_raw/", 1, ".json"))
    check(L, "silver/transactions_history : 10 villes", lake_partitions("silver/transactions_history/", "city", 10))
    check(L, "silver/transactions_clean : Parquet", lake_has("silver/transactions_clean/", 1, ".parquet"))
    check(L, "silver/transactions_clean : partition date", lake_partitions("silver/transactions_clean/", "date", 1))
    check(L, "gold/kpi_city_10min : table Delta", lake_has("gold/kpi_city_10min/_delta_log/", 2, ".json"))
    check(L, "gold/rejection_rate_sliding : table Delta", lake_has("gold/rejection_rate_sliding/_delta_log/", 1, ".json"))
    check(L, "gold/device_sessions : table Delta", lake_has("gold/device_sessions/_delta_log/", 1, ".json"), required=False)
    for ck in ["bronze_transactions_raw", "silver_clean", "gold_kpi"]:
        check(L, f"checkpoints/{ck}/offsets", lake_has(f"checkpoints/{ck}/offsets/", 1))
    check(L, "gold/graph_input : sommets", lake_has("gold/graph_input/vertices/", 1, ".parquet"))
    check(L, "gold/graph_input : aretes", lake_has("gold/graph_input/edges/", 1, ".parquet"))
    check(L, "gold/graph_analysis/anomalies : 4 types", lake_partitions("gold/graph_analysis/anomalies/", "anomaly_type", 4))
    check(L, "gold/graph_analysis/metrics", lake_has("gold/graph_analysis/metrics/", 1, ".parquet"))
    check(L, "gold/graph_analysis/_graphframes (resultats)", lake_has("gold/graph_analysis/_graphframes/", 4, ".parquet"))
    check(L, "gold/graph_analysis/_graphx (resultats Scala)", lake_has("gold/graph_analysis/_graphx/", 4, ".parquet"))
    check(L, "gold/monitor/exactly_once (demo)", lake_has("gold/monitor/exactly_once/", 1, ".parquet"), required=False)

# ------------------------------------------------------------------ bilan
ok_n = sum(1 for r in results if r[0] == "OK")
fail = [r for r in results if r[0] == "ECHEC"]
warn = [r for r in results if r[0] == "AVERT"]
print(f"\nBilan : {ok_n}/{len(results)} OK | {len(fail)} echec(s) obligatoire(s) | {len(warn)} avertissement(s)")
for r in fail:
    print(f"  A CORRIGER : {r[1]} / {r[2]} -> {r[3]}")
sys.exit(1 if fail else 0)
