# User Activity Monitoring System

## Overview

This project is a distributed real-time streaming analytics system built using:

- Apache Kafka
- Apache Spark Structured Streaming
- MongoDB
- Streamlit
- Docker
- Python

The system simulates real-time user activity from the MovieLens dataset and performs streaming analytics on user rating behavior.

---

# Architecture

```text
MovieLens Dataset
       ↓
Kafka Producer
       ↓
Kafka Topic
       ↓
Spark Structured Streaming
       ↓
MongoDB
       ↓
Realtime Dashboard
```

---

# Features

- Real-time streaming simulation
- Kafka-based event streaming
- Spark Structured Streaming analytics
- MongoDB realtime storage
- Streamlit realtime dashboard
- User activity monitoring
- Trending movie analytics
- Window-based streaming analytics

---

# Technologies Used

| Technology   | Purpose              |
| ------------ | -------------------- |
| Apache Kafka | Event streaming      |
| Apache Spark | Stream processing    |
| MongoDB      | NoSQL database       |
| Streamlit    | Realtime dashboard   |
| Docker       | Containerization     |
| Python       | Development language |

---

# Project Structure

```text
user-activity-monitoring/
│
├── data/
├── producer/
├── consumer/
├── dashboard/
├── database/
├── docker/
├── configs/
├── docs/
├── requirements.txt
└── README.md
```

---

# Dataset

Dataset used:

MovieLens Latest Dataset

Files:

- ratings.csv
- movies.csv
- links.csv
- tags.csv

Download:
[https://grouplens.org/datasets/movielens/latest/](https://grouplens.org/datasets/movielens/latest/)

---

# Setup Instructions

## 1. Clone Project

```bash
git clone <repository-url>
cd user-activity-monitoring
```

---

## 2. Active Virtual Environment

### Windows

venv\Scripts\activate

### Linux/Mac

source venv/bin/activate

### Setup hadoop(do it on each terminal and make sure you have hadoop dir)
```
$env:HADOOP_HOME="C:\hadoop"
$env:hadoop_home_dir="C:\hadoop"
$env:PATH+=";C:\hadoop\bin"
```
---

## 3. Install Dependencies

```bash
pip install -r requirements.txt
```

---

## 4. Start Docker Services

Go to docker folder:

```bash
cd docker
```

Start services:

```bash
docker compose up -d
```

---

## 5. Verify Containers

```bash
docker ps
```

Containers:

- zookeeper
- kafka
- mongodb

---

# Kafka Topic Setup

Enter Kafka container:

```bash
docker exec -it kafka bash
```

Create topic:

```bash
kafka-topics \
--create \
--topic ratings_topic \
--bootstrap-server localhost:9092
```

List topics:

```bash
kafka-topics \
--list \
--bootstrap-server localhost:9092
```

Exit:

```bash
exit
```

---

# Running the System(each terminal for one part ## )


## 1. Start Spark Consumer

```bash
cd consumer

spark-submit `
--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 `
mongodb_writer.py
```

---

## 2. Start Producer

```bash
cd producer
python producer.py
```

---

## 3. Start Dashboard

```bash
cd dashboard
streamlit run dashboard.py
```

## 4. Streaming Spark output(option)
```bash
cd consumer

spark-submit`
--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 `
spark_consumer.py
```
Dashboard URL:

```text
http://localhost:8501
```

---

# Streaming Simulation

The system simulates realtime user activity by:

- Splitting dataset into chunks
- Sending data continuously
- Using delay between chunks
- Generating artificial event timestamps

Example:

```python
chunk_size = radnint(50,100)

time.sleep(1, 5)
```

---

# Realtime Metrics

The dashboard displays:

- Active Users
- Total Ratings
- Average Rating
- Top Active Users
- Trending Movies
- Window-based Analytics

---

# MongoDB Collections

Database:

```text
user_activity_db
```

Collections:

```text
user_metrics
top_movies
```

---

# Performance Evaluation

The system can be evaluated using:

- Throughput
- Latency
- CPU Usage
- Memory Usage
- Streaming Scalability


# Authors

Project: User Activity Monitoring System

Course: Big Data

Dataset: MovieLens

Author: Tran Hoang Nam
#
