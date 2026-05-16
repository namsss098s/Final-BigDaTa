from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

from pymongo import MongoClient

# =========================
# MongoDB Connection
# =========================

mongo_client = MongoClient("mongodb://localhost:27017/")

db = mongo_client["user_activity_db"]

user_metrics_collection = db["user_metrics"]
top_movies_collection = db["top_movies"]

# =========================
# Spark Session
# =========================

spark = SparkSession.builder \
    .appName("MongoDBWriter") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# =========================
# Schema
# =========================

schema = StructType([
    StructField("userId", IntegerType()),
    StructField("movieId", IntegerType()),
    StructField("rating", DoubleType()),
    StructField("timestamp", LongType()),
    StructField("event_time", StringType())
])

# =========================
# Read Kafka Stream
# =========================

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "ratings_topic") \
    .option("startingOffsets", "latest") \
    .load()

# =========================
# Parse JSON
# =========================

json_df = df.selectExpr("CAST(value AS STRING)")

parsed_df = json_df.select(
    from_json(col("value"), schema).alias("data")
).select("data.*")

# =========================
# USER METRICS
# =========================

user_metrics_df = parsed_df.groupBy("userId") \
    .agg(
        count("*").alias("rating_count"),
        avg("rating").alias("avg_rating")
    )

# =========================
# TRENDING MOVIES
# =========================

movies_df = parsed_df.groupBy("movieId") \
    .count() \
    .orderBy(desc("count"))

# =========================
# Function Write MongoDB
# =========================

def write_user_metrics(batch_df, batch_id):

    data = batch_df.toPandas()

    for _, row in data.iterrows():

        user_metrics_collection.update_one(
            {"userId": int(row["userId"])},
            {
                "$set": {
                    "rating_count": int(row["rating_count"]),
                    "avg_rating": float(row["avg_rating"])
                }
            },
            upsert=True
        )

    print(f"User metrics batch written: {batch_id}")


def write_movies(batch_df, batch_id):

    data = batch_df.toPandas()

    for _, row in data.iterrows():

        top_movies_collection.update_one(
            {"movieId": int(row["movieId"])},
            {
                "$set": {
                    "count": int(row["count"])
                }
            },
            upsert=True
        )

    print(f"Movie metrics batch written: {batch_id}")

# =========================
# Streaming Query 1
# =========================

query1 = user_metrics_df.writeStream \
    .outputMode("complete") \
    .foreachBatch(write_user_metrics) \
    .start()

# =========================
# Streaming Query 2
# =========================

query2 = movies_df.writeStream \
    .outputMode("complete") \
    .foreachBatch(write_movies) \
    .start()

# =========================
# Wait
# =========================

spark.streams.awaitAnyTermination()