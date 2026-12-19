"""stream_pipeline.py : pipeline SahlPay Kafka -> Silver -> Gold (Delta), pour la demonstration.

Lancement (voir DEMO.md) :
  docker exec -d jupyter /bin/bash -c "/opt/spark/bin/spark-submit ... /workspace/notebooks/stream_pipeline.py > /workspace/notebooks/stream_pipeline.log 2>&1"
Arret propre : creer le fichier notebooks/STOP (il est supprime au demarrage suivant).
Reprise : relancer la meme commande ; les checkpoints sur MinIO reprennent aux bons offsets.
"""
import os
import sys
import time
from datetime import datetime

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, DateType

sys.path.insert(0, "/workspace/notebooks")
from sahlpay_schemas import tx_schema, merchants_schema

STOP_FILE = "/workspace/notebooks/STOP"
if os.path.exists(STOP_FILE):
    os.remove(STOP_FILE)

spark = (
    SparkSession.builder
    .appName("SahlPay-Pipeline-Demo")
    .config("spark.driver.host", "jupyter")
    .config("spark.driver.bindAddress", "0.0.0.0")
    .config("spark.executor.memory", "1g")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "sahlpay")
    .config("spark.hadoop.fs.s3a.secret.key", "sahlpay123")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

SILVER = "s3a://lake/silver/transactions_clean/"
GOLD_KPI = "s3a://lake/gold/kpi_city_10min/"
GOLD_REJ = "s3a://lake/gold/rejection_rate_sliding/"
GOLD_SES = "s3a://lake/gold/device_sessions/"
MONITOR = "s3a://lake/gold/monitor/exactly_once/"
CK = "s3a://lake/checkpoints/"


def log(msg):
    print(f"[{datetime.utcnow():%H:%M:%S}] {msg}", flush=True)


# ------------------------------------------------------------------ Silver
raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:19092")
       .option("subscribe", "transactions")
       .option("startingOffsets", "earliest")
       .option("failOnDataLoss", "false")
       .load())

parsed = (raw.select(F.col("value").cast("string").alias("json"))
          .withColumn("e", F.from_json("json", tx_schema))
          .select("e.*")
          .filter(F.col("tx_id").isNotNull() & F.col("event_time").isNotNull()))

dedup = (parsed.withWatermark("event_time", "20 minutes")
         .dropDuplicates(["tx_id", "status"]))

merchants = (spark.read.schema(merchants_schema)
             .json("s3a://lake/bronze/reference/merchants.json")
             .select("merchant_id", F.col("category").alias("merchant_category")))

band = (F.when(F.col("amount_mad").isNull(), F.lit(None).cast("string"))
         .when(F.col("amount_mad") < 50, "micro")
         .when(F.col("amount_mad") <= 2000, "standard")
         .otherwise("eleve"))

silver_df = (dedup
             .join(F.broadcast(merchants), dedup.payee_id == merchants.merchant_id, "left")
             .drop("merchant_id")
             .withColumn("amount_band", band)
             .withColumn("date", F.to_date("event_time")))

q_silver = (silver_df.writeStream.format("parquet").outputMode("append")
            .option("path", SILVER)
            .option("checkpointLocation", CK + "silver_clean/")
            .partitionBy("city", "date")
            .trigger(processingTime="30 seconds")
            .queryName("silver_clean")
            .start())

# ------------------------------------------------------------------ Gold (lecture de Silver en flux)
silver_schema = StructType(tx_schema.fields + [
    StructField("merchant_category", StringType()),
    StructField("amount_band", StringType()),
    StructField("date", DateType()),
])

silver_stream = (spark.readStream.format("parquet")
                 .schema(silver_schema)
                 .option("maxFilesPerTrigger", 50)
                 .load(SILVER))


def ensure_delta_table(path, ddl):
    spark.createDataFrame([], ddl).write.format("delta").mode("ignore").save(path)


def make_merge(path, keys, view):
    """Upsert idempotent : rejouer un micro-batch reecrit les memes valeurs."""
    cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)

    def _merge(batch_df, batch_id):
        out = (batch_df.withColumn("window_start", F.col("window.start"))
               .withColumn("window_end", F.col("window.end"))
               .drop("window"))
        out.createOrReplaceTempView(view)
        out.sparkSession.sql(
            f"MERGE INTO delta.`{path}` t USING {view} s ON {cond} "
            "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
    return _merge


ensure_delta_table(GOLD_KPI,
                   "city string, window_start timestamp, window_end timestamp, "
                   "nb_events long, nb_tx long, total_mad double")
kpi = (silver_stream.withWatermark("event_time", "10 minutes")
       .groupBy(F.window("event_time", "10 minutes").alias("window"), "city")
       .agg(F.count("*").alias("nb_events"),
            F.sum(F.when(F.col("status") == "COMPLETED", 1).otherwise(0)).alias("nb_tx"),
            F.round(F.sum(F.when(F.col("status") == "COMPLETED", F.col("amount_mad"))
                           .otherwise(0.0)), 2).alias("total_mad")))
q_kpi = (kpi.writeStream.outputMode("update")
         .foreachBatch(make_merge(GOLD_KPI, ["city", "window_start"], "upd_kpi"))
         .option("checkpointLocation", CK + "gold_kpi/")
         .trigger(processingTime="30 seconds")
         .queryName("gold_kpi").start())

ensure_delta_table(GOLD_REJ,
                   "city string, window_start timestamp, window_end timestamp, nb_events long, "
                   "nb_rejected long, nb_decided long, rejection_rate double, rejection_rate_decided double")
rej = (silver_stream.withWatermark("event_time", "10 minutes")
       .groupBy(F.window("event_time", "10 minutes", "5 minutes").alias("window"), "city")
       .agg(F.count("*").alias("nb_events"),
            F.sum(F.when(F.col("status") == "REJECTED", 1).otherwise(0)).alias("nb_rejected"),
            F.sum(F.when(F.col("status").isin("COMPLETED", "REJECTED"), 1).otherwise(0)).alias("nb_decided"))
       .withColumn("rejection_rate", F.round(F.col("nb_rejected") / F.col("nb_events"), 4))
       .withColumn("rejection_rate_decided", F.round(F.col("nb_rejected") / F.col("nb_decided"), 4)))
q_rej = (rej.writeStream.outputMode("update")
         .foreachBatch(make_merge(GOLD_REJ, ["city", "window_start"], "upd_rej"))
         .option("checkpointLocation", CK + "gold_rejection/")
         .trigger(processingTime="30 seconds")
         .queryName("gold_rejection").start())

ses = (silver_stream.withWatermark("event_time", "2 minutes")
       .groupBy("device_id", F.session_window("event_time", "5 minutes"))
       .agg(F.sum(F.when(F.col("status") == "INITIATED", 1).otherwise(0)).alias("nb_tx"),
            F.count("*").alias("nb_events"),
            F.min("event_time").alias("first_event"),
            F.max("event_time").alias("last_event"))
       .select("device_id",
               F.col("session_window.start").alias("session_start"),
               F.col("session_window.end").alias("session_end"),
               "nb_tx", "nb_events",
               (F.unix_timestamp("last_event") - F.unix_timestamp("first_event")).alias("duration_s")))
q_ses = (ses.writeStream.format("delta").outputMode("append")
         .option("checkpointLocation", CK + "gold_sessions/")
         .trigger(processingTime="30 seconds")
         .queryName("gold_sessions").start(GOLD_SES))


# ------------------------------------------------------------------ suivi exactly-once (pour le tableau de bord)
def monitor_once():
    """Compare Kafka et Silver (lu par Spark : seuls les fichiers valides du journal sont comptes)."""
    try:
        k = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:19092")
             .option("subscribe", "transactions")
             .option("startingOffsets", "earliest").option("endingOffsets", "latest").load())
        kafka_total = k.count()
        s = spark.read.parquet(SILVER)
        silver_rows = s.count()
        silver_distinct = s.select("tx_id", "status").distinct().count()
        row = [(datetime.utcnow(), kafka_total, silver_rows, silver_distinct, silver_rows - silver_distinct)]
        (spark.createDataFrame(row, "ts timestamp, kafka_total long, silver_rows long, "
                                    "silver_distinct long, silver_duplicates long")
         .coalesce(1).write.mode("append").parquet(MONITOR))
        log(f"suivi : kafka={kafka_total} silver={silver_rows} distincts={silver_distinct} "
            f"doublons_silver={silver_rows - silver_distinct}")
    except Exception as exc:                       # Silver peut ne pas exister avant le 1er micro-batch
        log(f"suivi ignore ({type(exc).__name__})")


def progress():
    for q in spark.streams.active:
        p = q.lastProgress
        if p:
            log(f"{q.name:15s} batch={p['batchId']:>4}  lignes={p['numInputRows']:>6}")


log("pipeline demarre : " + ", ".join(sorted(q.name for q in spark.streams.active)))
log(f"arret propre : creer le fichier {STOP_FILE}")
last_log = last_mon = 0.0
try:
    while not os.path.exists(STOP_FILE):
        now = time.time()
        failed = [q for q in spark.streams.active if q.exception() is not None]
        if failed:
            log(f"ERREUR dans {failed[0].name} : {failed[0].exception()}")
            break
        if now - last_log >= 15:
            progress()
            last_log = now
        if now - last_mon >= 30:
            monitor_once()
            last_mon = now
        time.sleep(2)
finally:
    log("arret des requetes...")
    for q in spark.streams.active:
        q.stop()
    log("pipeline arrete")
    spark.stop()
