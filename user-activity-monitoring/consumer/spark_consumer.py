from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Create Spark Session
spark = SparkSession.builder \
    .appName("UserActivityMonitoring") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Schema
schema = StructType([
    StructField("userId", IntegerType()),
    StructField("movieId", IntegerType()),
    StructField("rating", DoubleType()),
    StructField("timestamp", LongType()),
    StructField("event_time", StringType())
])

# Read Kafka Stream
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "ratings_topic") \
    .option("startingOffsets", "latest") \
    .load()

# Convert binary to string
json_df = df.selectExpr("CAST(value AS STRING)")

# Parse JSON
parsed_df = json_df.select(
    from_json(col("value"), schema).alias("data")
).select("data.*")

# Convert event_time to timestamp
parsed_df = parsed_df.withColumn(
    "event_time",
    to_timestamp(col("event_time"))
)

# =========================
# 1. USER METRICS
# =========================

user_metrics_df = parsed_df.groupBy("userId") \
    .agg(
        count("*").alias("rating_count"),
        avg("rating").alias("avg_rating")
    )

# =========================
# 2. TOP ACTIVE USERS
# =========================

top_users_df = parsed_df.groupBy("userId") \
    .count() \
    .orderBy(desc("count"))

# =========================
# 3. TRENDING MOVIES
# =========================

trending_movies_df = parsed_df.groupBy("movieId") \
    .count() \
    .orderBy(desc("count"))

# =========================
# 4. WINDOW ANALYTICS
# =========================

window_df = parsed_df.groupBy(
    window(col("event_time"), "1 minute")
).count()

# =========================
# QUERY 1
# =========================

query1 = user_metrics_df.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .queryName("UserMetrics") \
    .start()

# =========================
# QUERY 2
# =========================

query2 = top_users_df.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .queryName("TopUsers") \
    .start()

# =========================
# QUERY 3
# =========================

query3 = trending_movies_df.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .queryName("TrendingMovies") \
    .start()

# =========================
# QUERY 4
# =========================

query4 = window_df.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .queryName("WindowAnalytics") \
    .start()

# Wait
spark.streams.awaitAnyTermination()