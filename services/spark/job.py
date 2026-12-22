"""
Spark Structured Streaming analiz işi (analiz katmanı).

traffic.raw topic'indeki şerit ölçümlerini olay zamanına (ts_ms) göre sabit
pencerelerde kavşak bazında toplar ve göstergeleri traffic.metrics topic'ine yazar:
  avg_queue            kavşağa giren şeritlerdeki toplam duran araç (adım ortalaması)
  max_queue            pencerede tek şeritte görülen en uzun kuyruk
  queue_main_per_lane  ana arter şeritlerinde şerit başına ortalama kuyruk
  queue_side_per_lane  yan yol şeritlerinde şerit başına ortalama kuyruk
  avg_waiting          araç başına ortalama birikmiş bekleme süresi (sn)
  avg_speed            araçlı şeritlerde ortalama hız (m/s)
  avg_occupancy        ortalama şerit doluluğu (%)

Pencere, watermark geçince bir kez yayınlanır (append modu). Her mikro-batch'in
işlem hızı (kayıt/sn) pipeline.stats topic'ine gönderilir.
Kontrol kararı burada VERİLMEZ.
"""
import json
import os
import time

from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.sql.streaming import StreamingQueryListener

KAFKA_BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP"]
TOPIC_RAW = os.environ["TOPIC_RAW"]
TOPIC_METRICS = os.environ["TOPIC_METRICS"]
TOPIC_STATS = os.environ["TOPIC_STATS"]
WINDOW_SECONDS = int(os.environ.get("WINDOW_SECONDS", "3"))
WATERMARK_SECONDS = int(os.environ.get("WATERMARK_SECONDS", "1"))
TRIGGER_SECONDS = int(os.environ.get("TRIGGER_SECONDS", "1"))
CHECKPOINT = os.environ.get("SPARK_CHECKPOINT", "/tmp/spark-checkpoint")

RAW_SCHEMA = T.StructType([
    T.StructField("run_id", T.StringType()),
    T.StructField("junction_id", T.StringType()),
    T.StructField("lane_id", T.StringType()),
    T.StructField("approach", T.StringType()),
    T.StructField("program_id", T.StringType()),
    T.StructField("sim_time", T.DoubleType()),
    T.StructField("ts_ms", T.LongType()),
    T.StructField("lanes_in_junction", T.IntegerType()),
    T.StructField("vehicle_count", T.IntegerType()),
    T.StructField("halting_count", T.IntegerType()),
    T.StructField("waiting_time", T.DoubleType()),
    T.StructField("mean_speed", T.DoubleType()),
    T.StructField("occupancy", T.DoubleType()),
])


def parse_raw(df):
    return (
        df.select(F.from_json(F.col("value").cast("string"), RAW_SCHEMA).alias("m"))
        .select("m.*")
        .where(F.col("run_id").isNotNull())
        .withColumn("event_time", (F.col("ts_ms") / 1000).cast("timestamp"))
    )


def aggregate(raw):
    """Pencere başına kavşak göstergeleri (hem akış hem batch testte kullanılır)."""
    is_main = F.col("approach") == "main"
    is_side = F.col("approach") == "side"
    agg = (
        raw.groupBy(F.window("event_time", f"{WINDOW_SECONDS} seconds"), "run_id", "junction_id")
        .agg(
            F.count("*").alias("samples"),
            F.first("lanes_in_junction").alias("lanes"),
            F.avg("halting_count").alias("avg_lane_queue"),
            F.max("halting_count").alias("max_queue"),
            F.avg(F.when(is_main, F.col("halting_count"))).alias("queue_main_per_lane"),
            F.avg(F.when(is_side, F.col("halting_count"))).alias("queue_side_per_lane"),
            F.sum("waiting_time").alias("sum_waiting"),
            F.sum("vehicle_count").alias("sum_vehicles"),
            F.avg(F.when(F.col("vehicle_count") > 0, F.col("mean_speed"))).alias("avg_speed_moving"),
            F.avg("mean_speed").alias("avg_speed_all"),
            F.avg("occupancy").alias("avg_occupancy"),
            F.max("sim_time").alias("last_sim_time"),
            F.max("ts_ms").alias("max_src_ts_ms"),
            F.max_by("program_id", "ts_ms").alias("program_id"),
        )
    )
    return agg.select(
        "run_id", "junction_id", "program_id",
        (F.col("window.start").cast("double") * 1000).cast("long").alias("window_start_ms"),
        (F.col("window.end").cast("double") * 1000).cast("long").alias("window_end_ms"),
        (F.col("samples") / F.col("lanes")).cast("int").alias("steps"),
        F.col("samples").cast("int").alias("samples"),
        (F.col("avg_lane_queue") * F.col("lanes")).alias("avg_queue"),
        F.col("max_queue").cast("double").alias("max_queue"),
        F.coalesce("queue_main_per_lane", F.lit(0.0)).alias("queue_main_per_lane"),
        F.coalesce("queue_side_per_lane", F.lit(0.0)).alias("queue_side_per_lane"),
        F.when(F.col("sum_vehicles") > 0, F.col("sum_waiting") / F.col("sum_vehicles"))
         .otherwise(F.lit(0.0)).alias("avg_waiting"),
        F.coalesce("avg_speed_moving", "avg_speed_all").alias("avg_speed"),
        "avg_occupancy", "last_sim_time", "max_src_ts_ms",
    )


class StatsListener(StreamingQueryListener):
    """Her mikro-batch'in işlem istatistiğini toplar (foreachBatch içinde Kafka'ya yazılır)."""

    def __init__(self):
        self.pending = []

    def onQueryStarted(self, event):
        pass

    def onQueryProgress(self, event):
        p = event.progress
        self.pending.append({
            "component": "spark", "batch_id": int(p.batchId), "ts_ms": int(time.time() * 1000),
            "input_rows": int(p.numInputRows),
            "input_rows_per_sec": float(p.inputRowsPerSecond or 0.0),
            "processed_rows_per_sec": float(p.processedRowsPerSecond or 0.0),
            "batch_duration_ms": float((p.durationMs or {}).get("triggerExecution", 0)),
        })

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        pass


def main():
    spark = SparkSession.builder.appName("adaptif-trafik-analiz").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    listener = StatsListener()
    spark.streams.addListener(listener)
    state = {"run_id": ""}

    raw = parse_raw(
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC_RAW)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    ).withWatermark("event_time", f"{WATERMARK_SECONDS} seconds")

    metrics = aggregate(raw)

    def write_batch(batch_df, batch_id):
        out = batch_df.withColumn("emit_ts_ms", F.lit(int(time.time() * 1000)).cast("long")).cache()
        rows = out.select("run_id").distinct().collect()
        if rows:
            state["run_id"] = rows[-1]["run_id"]
            (out.select(F.col("junction_id").alias("key"), F.to_json(F.struct(*out.columns)).alias("value"))
             .write.format("kafka").option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
             .option("topic", TOPIC_METRICS).save())
            for r in out.select("junction_id", "avg_queue", "avg_waiting", "last_sim_time").collect():
                print(f"[metrics] {state['run_id']} {r['junction_id']} t={r['last_sim_time']:.0f} "
                      f"kuyruk={r['avg_queue']:.1f} bekleme={r['avg_waiting']:.1f}", flush=True)
        out.unpersist()

        stats, listener.pending = listener.pending, []
        if stats:
            for s in stats:
                s["run_id"] = state["run_id"]
            (spark.createDataFrame([(s["component"], json.dumps(s)) for s in stats], ["key", "value"])
             .write.format("kafka").option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
             .option("topic", TOPIC_STATS).save())

    (
        metrics.writeStream.outputMode("append")
        .foreachBatch(write_batch)
        .option("checkpointLocation", CHECKPOINT)
        .trigger(processingTime=f"{TRIGGER_SECONDS} seconds")
        .start()
        .awaitTermination()
    )


if __name__ == "__main__":
    main()
