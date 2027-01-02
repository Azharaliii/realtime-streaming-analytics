import os
import sys
import time

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
os.environ["HADOOP_HOME"] = r"D:\hadoop"
os.environ["PATH"] += r";D:\hadoop\bin"

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, udf
from pyspark.sql.types import StructType, StringType, IntegerType
from textblob import TextBlob

spark = SparkSession.builder \
    .appName("RealTimeStreamingAnalytics") \
    .master("local[2]") \
    .config("spark.sql.shuffle.partitions", "2") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = StructType() \
    .add("id", IntegerType()) \
    .add("post_id", StringType()) \
    .add("user", StringType()) \
    .add("timestamp", StringType()) \
    .add("text", StringType())


def analyze_sentiment(text):
    polarity = TextBlob(text or "").sentiment.polarity
    if polarity > 0:
        return "Positive"
    if polarity < 0:
        return "Negative"
    return "Neutral"


sentiment_udf = udf(analyze_sentiment, StringType())

raw = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "social-posts") \
    .option("startingOffsets", "latest") \
    .option("maxOffsetsPerTrigger", 10000) \
    .load()

posts = raw.select(from_json(col("value").cast("string"), schema).alias("d")) \
    .select("d.*") \
    .where(col("post_id").isNotNull() & col("text").isNotNull())

analyzed = posts.withColumn("sentiment", sentiment_udf(col("text")))

SQL = """INSERT INTO sentiment_results
(id, post_id, username, posted_at, text, sentiment)
VALUES %s ON CONFLICT (post_id) DO NOTHING"""


def save_to_postgres(batch_df, batch_id):
    start = time.time()
    records = [(r["id"], r["post_id"], r["user"], r["timestamp"], r["text"], r["sentiment"])
               for r in batch_df.toLocalIterator()]
    if not records:
        return

    connection = psycopg2.connect(host="localhost", port=5432, database="analytics",
                                  user="admin", password="analytics123")
    try:
        with connection, connection.cursor() as cursor:
            execute_values(cursor, SQL, records, page_size=1000)
    finally:
        connection.close()

    print(f"Batch {batch_id}: {len(records)} posts in {time.time() - start:.1f}s", flush=True)


query = analyzed.writeStream \
    .foreachBatch(save_to_postgres) \
    .option("checkpointLocation", "checkpoints/sentiment") \
    .start()

print("Spark is listening...", flush=True)
query.awaitTermination()