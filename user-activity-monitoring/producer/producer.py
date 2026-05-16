from kafka import KafkaProducer
import pandas as pd
import json
import time
from datetime import datetime
from random import randint

# Kết nối Kafka
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Đọc dataset
df = pd.read_csv("../data/ratings.csv")

print("Dataset loaded:")
print(df.head())

# Chunk size
chunk_size = randint(50, 150)

# Streaming simulation
for i in range(0, len(df), chunk_size):

    chunk = df.iloc[i:i + chunk_size]

    print(f"\nSending chunk {i // chunk_size + 1}")

    for _, row in chunk.iterrows():

        message = {
            "userId": int(row["userId"]),
            "movieId": int(row["movieId"]),
            "rating": float(row["rating"]),
            "timestamp": int(row["timestamp"]),
            "event_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        }

        producer.send(
            "ratings_topic",
            value=message
        )

        print(message)

    producer.flush()

    print(f"Chunk sent: {len(chunk)} records")

    # Delay realtime simulation
    time.sleep(randint(1, 5))

print("Streaming completed")