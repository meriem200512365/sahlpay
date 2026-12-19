# Démo de soutenance SahlPay : pipeline en direct + tableau de bord Streamlit

```
producer.py (PC) → Kafka → Spark (script stream_pipeline.py, conteneur jupyter)
                        → MinIO : Silver (Parquet) / Gold (Delta)
                        → Streamlit (PC) : lit MinIO et Kafka toutes les 10 s
```

## 1. Installation (une seule fois)

```powershell
cd C:\Users\User\sahlpay
.\.venv\Scripts\Activate.ps1
pip install -r dashboard\requirements.txt minio
```
Ajoute à `.gitignore` : `notebooks/STOP`, `notebooks/*.log`, `demo_snapshot/`.

## 2. Vérifier le projet (veille du rendu et de la soutenance)

```powershell
python tools\verify_project.py
```
Chaque ligne indique `OK`, `ECHEC` (obligatoire) ou `AVERT` (facultatif). Corrige les `ECHEC`, relance, jusqu'à `0 echec(s) obligatoire(s)`.

## 3. Avant la soutenance : prévoir 15 minutes

Le tableau de bord n'est parlant que si le pipeline tourne depuis quelques minutes (premières fenêtres Gold : ~2 min ; sessions d'appareils : ~7 min).

1. **Docker** : `docker compose up -d`, puis `docker compose ps` (6 services `Up`).
2. **Cœurs libres** : aucun notebook Spark ouvert. http://localhost:8080 doit afficher 2 Workers et **0 Running Applications**.
3. **Pipeline** (une ligne) :
```powershell
docker exec -d jupyter /bin/bash -c "/opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262,io.delta:delta-spark_2.12:3.2.0 /workspace/notebooks/stream_pipeline.py > /workspace/notebooks/stream_pipeline.log 2>&1"
```
Suivre les logs dans une autre fenêtre :
```powershell
Get-Content notebooks\stream_pipeline.log -Wait -Tail 20
```
On attend `pipeline demarre : gold_kpi, gold_rejection, gold_sessions, silver_clean`, puis des lignes `batch=… lignes=…` toutes les 15 s.
4. **Producteur** (fenêtre PowerShell séparée, venv actif) :
```powershell
python data\producer.py --mode kafka --rate 20
```
5. **Tableau de bord** :
```powershell
streamlit run dashboard\app.py
```
→ http://localhost:8501
6. **Onglets du navigateur à garder ouverts** : 8501 (tableau de bord), 4040 → *Structured Streaming*, 8080 (Spark Master), 9001 (console MinIO).

## 4. Déroulé de 10 minutes

| Durée | Ce qu'on montre | Où |
|---|---|---|
| 1 min | Architecture, schéma Kafka → Spark → Bronze/Silver/Gold → graphes | Rapport |
| 2 min | Flux en direct : messages Kafka, débit, dernière fenêtre Gold, version Delta | Streamlit, onglet *En direct* |
| 1 min | Spark UI : 4 requêtes actives, débit d'entrée | 4040 → Structured Streaming |
| 3 min | **Reprise après arrêt** (voir ci-dessous) | Terminal + onglet *Exactly-once* |
| 2 min | Graphes : liste motivée, visualisation d'un cas, GraphX = GraphFrames (0 écart) | Streamlit, onglet *Graphe et anomalies* |
| 1 min | Limites et conclusion | : |

## 5. Démo de la reprise après arrêt (exactly-once)

1. Onglet *Exactly-once* ouvert : « Doublons dans Silver » = 0, Silver rejoint Kafka au retard près.
2. Arrêt propre du pipeline :
```powershell
New-Item notebooks\STOP -ItemType File
```
(le log affiche `pipeline arrete` après le micro-batch en cours, environ 30 à 60 s).
3. Le **producteur continue** 1 à 2 minutes : « Messages Kafka » monte, « Lignes Silver » reste figé.
4. Redémarrage : relancer **la même commande** `docker exec -d jupyter ...` (le script supprime lui-même le fichier `STOP`).
5. Le premier micro-batch lit l'arriéré (voir `lignes=` dans le log). Après 1 à 2 minutes, Silver rattrape Kafka : « Doublons éliminés » ≈ 2 % et « Doublons dans Silver » = 0.
6. Explication à dire : offsets lus dans le checkpoint (`lake/checkpoints/silver_clean/offsets`), source rejouable (Kafka), sink Parquet à journal de commit et Delta transactionnel → **exactly-once**.

## 6. Plan B : si Docker ou le réseau pose problème

Prépare un instantané la veille (cluster démarré, pipeline ayant tourné) :
```powershell
mkdir demo_snapshot
docker run --rm --network sahlpay-net -v "${PWD}\demo_snapshot:/snap" --entrypoint /bin/sh pgsty/mc -c "mc alias set local http://minio:9000 sahlpay sahlpay123 && mc mirror --overwrite local/lake/gold /snap/gold"
```
Le jour J, sans cluster :
```powershell
$env:SAHLPAY_STORE = "local"
streamlit run dashboard\app.py
```
Le tableau de bord lit alors l'instantané (la source est indiquée en haut de la page). Garde aussi les captures et une courte vidéo de l'écran du pipeline.

## 7. Dépannage

| Symptôme | Cause et solution |
|---|---|
| Rien dans `stream_pipeline.log` | `docker compose ps` ; relance la commande ; vérifie qu'aucun notebook Spark n'occupe les 4 cœurs (8080) |
| `Initial job has not accepted any resources` | Une autre session occupe les cœurs : `spark.stop()` dans les notebooks |
| Onglet *En direct* : « Kafka indisponible » | `docker compose ps` (kafka `Up`), port 9092 libre |
| « Table Gold indisponible » | Le pipeline n'a pas encore écrit : attendre 1 à 2 minutes |
| Onglet *Sessions* vide | Normal avant ~7 minutes (sessions écrites une fois fermées) |
| Onglet *Exactly-once* vide | Le suivi s'écrit toutes les 30 s ; attendre |
| Erreur au démarrage de Streamlit | `pip install -r dashboard\requirements.txt` dans le venv actif |
