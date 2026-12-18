"""
Spark Structured Streaming işi.

1. AŞAMA (şu an): traffic.raw topic'ini okur, kavşak bazında pencereli özet
çıkarıp konsola yazar. Amaç: Kafka -> Spark bağlantısının çalıştığını görmek.

3. AŞAMA: Göstergeler (kuyruk, bekleme, hız, doluluk) traffic.metrics topic'ine
yazılacak; işlem hızı pipeline.stats topic'ine gönderilecek.
"""
import os

from pyspark.sql import SparkSession, functions as F, types as T

KAFKA_BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP"]
TOPIC_RAW = os.environ["TOPIC_RAW"]
WINDOW_SECONDS = int(os.environ.get("WINDOW_SECONDS", "5"))
WATERMARK_SECONDS = int(os.environ.get("WATERMARK_SECONDS", "5"))

# traffic.raw mesaj şeması (docs/veri_sozlesmesi.md)
RAW_SCHEMA = T.StructType([
    T.StructField("run_id", T.StringType()),
    T.StructField("junction_id", T.StringType()),
    T.StructField("lane_id", T.StringType()),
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


def main():
    spark = SparkSession.builder.appName("adaptif-trafik-analiz").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC_RAW)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
        .select(F.from_json(F.col("value").cast("string"), RAW_SCHEMA).alias("m"))
        .select("m.*")
        .withColumn("event_time", (F.col("ts_ms") / 1000).cast("timestamp"))
    )

    summary = (
        raw.withWatermark("event_time", f"{WATERMARK_SECONDS} seconds")
        .groupBy(F.window("event_time", f"{WINDOW_SECONDS} seconds"), "run_id", "junction_id")
        .agg(
            F.count("*").alias("samples"),
            F.sum("halting_count").alias("sum_halting"),
            F.avg("mean_speed").alias("avg_speed"),
        )
    )

    (
        summary.writeStream.outputMode("update")
        .format("console")
        .option("truncate", "false")
        .trigger(processingTime="2 seconds")
        .start()
        .awaitTermination()
    )


if __name__ == "__main__":
    main()
