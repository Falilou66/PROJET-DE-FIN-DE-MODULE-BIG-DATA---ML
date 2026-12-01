"""Spark Structured Streaming : Kafka -> parsing -> qualité -> dédoublonnage -> Parquet.

Lancement (depuis le conteneur jupyter, cluster standalone) :
  spark-submit --master spark://spark-master:7077 /work/streaming/stream_orders.py
Options utiles :
  --available-now   traite tout le backlog puis s'arrête (pratique pour tester la reprise)
  --starting latest / earliest (n'a d'effet qu'au PREMIER démarrage ; ensuite le checkpoint décide)

Garanties : lecture Kafka suivie via les offsets du checkpoint + sink fichiers (log de métadonnées)
=> exactly-once de bout en bout pour le sink Parquet. Le dédoublonnage par order_id
(état conservé dans le checkpoint) retire les doublons applicatifs.
"""
import argparse

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField, StructType)

SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("event_type", StringType()),
    StructField("source", StringType()),
    StructField("order_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("customer_state", StringType()),
    StructField("customer_zip_prefix", IntegerType()),
    StructField("seller_state", StringType()),
    StructField("seller_zip_prefix", IntegerType()),
    StructField("main_category", StringType()),
    StructField("n_items", IntegerType()),
    StructField("n_sellers", IntegerType()),
    StructField("total_price", DoubleType()),
    StructField("total_freight", DoubleType()),
    StructField("total_weight_g", DoubleType()),
    StructField("total_volume_cm3", DoubleType()),
    StructField("order_purchase_timestamp", StringType()),
    StructField("order_approved_at", StringType()),
    StructField("order_estimated_delivery_date", StringType()),
    StructField("produced_at", StringType()),
])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="kafka:9092")
    ap.add_argument("--topic", default="orders.events")
    ap.add_argument("--out", default="/data/stream")
    ap.add_argument("--checkpoint", default="/data/checkpoints")
    ap.add_argument("--starting", default="earliest")
    ap.add_argument("--available-now", action="store_true")
    a = ap.parse_args()

    spark = (SparkSession.builder.appName("olist-kafka-streaming")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", a.bootstrap)
           .option("subscribe", a.topic)
           .option("startingOffsets", a.starting)
           .option("failOnDataLoss", "false")
           .option("maxOffsetsPerTrigger", 5000)
           .load())

    parsed = (raw.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_value"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_ts"))
        .withColumn("j", F.from_json("raw_value", SCHEMA)))

    # Validité : JSON parsable + order_id présent + dates clés présentes
    is_valid = (F.col("j").isNotNull() & F.col("j.order_id").isNotNull()
                & F.col("j.order_approved_at").isNotNull()
                & F.col("j.order_estimated_delivery_date").isNotNull()
                & (F.col("j.total_price") >= 0))

    invalid = (parsed.filter(~is_valid)
               .select("kafka_key", "raw_value", "kafka_partition", "kafka_offset", "kafka_ts"))

    valid = (parsed.filter(is_valid).select("j.*", "kafka_partition", "kafka_offset", "kafka_ts")
             .withColumn("order_purchase_timestamp", F.to_timestamp("order_purchase_timestamp"))
             .withColumn("order_approved_at", F.to_timestamp("order_approved_at"))
             .withColumn("order_estimated_delivery_date", F.to_timestamp("order_estimated_delivery_date"))
             .withColumn("ingested_at", F.current_timestamp())
             # Dédoublonnage par order_id ; état purgé via watermark sur l'horodatage Kafka
             .withWatermark("kafka_ts", "1 day")
             .dropDuplicatesWithinWatermark(["order_id"]))

    trigger = {"availableNow": True} if a.available_now else {"processingTime": "10 seconds"}

    q_valid = (valid.writeStream.format("parquet").outputMode("append")
               .option("path", f"{a.out}/valid")
               .option("checkpointLocation", f"{a.checkpoint}/valid")
               .trigger(**trigger).queryName("valid_orders").start())

    q_invalid = (invalid.writeStream.format("parquet").outputMode("append")
                 .option("path", f"{a.out}/invalid")
                 .option("checkpointLocation", f"{a.checkpoint}/invalid")
                 .trigger(**trigger).queryName("invalid_messages").start())

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
