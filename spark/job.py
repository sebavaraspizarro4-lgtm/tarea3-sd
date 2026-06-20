from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, count, avg, expr,
    percentile_approx, sum as spark_sum
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    IntegerType, TimestampType
)
import os, time

KAFKA_BROKER  = os.getenv("KAFKA_BROKER", "kafka:9092")
ES_HOST       = os.getenv("ES_HOST", "elasticsearch")
ES_PORT       = os.getenv("ES_PORT", "9200")
METRICS_TOPIC = "metrics-topic"
ES_INDEX      = "metrics-aggregated"

# Esperar a que Kafka esté listo
print("Spark esperando 30 segundos para que Kafka esté listo...")
time.sleep(30)

spark = SparkSession.builder \
    .appName("MetricsStreaming") \
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
            "org.elasticsearch:elasticsearch-spark-30_2.12:8.11.0") \
    .config("es.nodes", ES_HOST) \
    .config("es.port", ES_PORT) \
    .config("es.nodes.wan.only", "true") \
    .config("es.index.auto.create", "true") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("timestamp",   DoubleType(),  True),
    StructField("event",       StringType(),  True),
    StructField("zone_id",     StringType(),  True),
    StructField("query_type",  StringType(),  True),
    StructField("latency_ms",  DoubleType(),  True),
    StructField("cache_key",   StringType(),  True),
    StructField("retry_count", IntegerType(), True),
])

raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKER) \
    .option("subscribe", METRICS_TOPIC) \
    .option("startingOffsets", "earliest") \
    .option("failOnDataLoss", "false") \
    .load()

parsed = raw.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*") \
 .withColumn("event_time", (col("timestamp")).cast(TimestampType()))

aggregated = parsed \
    .withWatermark("event_time", "2 minutes") \
    .groupBy(window(col("event_time"), "1 minute", "30 seconds")) \
    .agg(
        count("*").alias("total_queries"),
        spark_sum(expr("CASE WHEN event='hit' THEN 1 ELSE 0 END")).alias("hits"),
        spark_sum(expr("CASE WHEN event='miss' THEN 1 ELSE 0 END")).alias("misses"),
        spark_sum(expr("CASE WHEN event='retry' THEN 1 ELSE 0 END")).alias("retries"),
        spark_sum(expr("CASE WHEN event='dlq' THEN 1 ELSE 0 END")).alias("dlq_count"),
        avg("latency_ms").alias("avg_latency_ms"),
        percentile_approx("latency_ms", 0.5).alias("p50_latency_ms"),
        percentile_approx("latency_ms", 0.95).alias("p95_latency_ms"),
    ) \
    .withColumn("hit_rate",   col("hits")    / col("total_queries")) \
    .withColumn("retry_rate", col("retries") / col("total_queries")) \
    .withColumn("window_start", col("window.start").cast("string")) \
    .withColumn("window_end",   col("window.end").cast("string")) \
    .drop("window")

def write_to_es(batch_df, batch_id):
    if batch_df.count() == 0:
        return
    try:
        batch_df.write \
            .format("org.elasticsearch.spark.sql") \
            .option("es.resource", ES_INDEX) \
            .option("es.nodes", ES_HOST) \
            .option("es.port", ES_PORT) \
            .option("es.nodes.wan.only", "true") \
            .mode("append") \
            .save()
        print(f"[Spark] Batch {batch_id} escrito en Elasticsearch ({batch_df.count()} registros)")
    except Exception as e:
        print(f"[Spark] Error escribiendo batch {batch_id}: {e}")

query = aggregated.writeStream \
    .foreachBatch(write_to_es) \
    .outputMode("update") \
    .trigger(processingTime="30 seconds") \
    .start()

print("Spark Structured Streaming iniciado. Procesando metrics-topic...")
query.awaitTermination()
