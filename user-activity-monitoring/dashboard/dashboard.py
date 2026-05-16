import streamlit as st
import pandas as pd
from pymongo import MongoClient
import time

# =========================
# MongoDB Connection
# =========================

client = MongoClient("mongodb://localhost:27017/")

db = client["user_activity_db"]

user_metrics = db["user_metrics"]
top_movies = db["top_movies"]

# =========================
# Streamlit Config
# =========================

st.set_page_config(
    page_title="User Activity Monitoring",
    layout="wide"
)

st.title("🎬 User Activity Monitoring Dashboard")

# =========================
# Auto Refresh
# =========================

refresh_button = st.button("Refresh Dashboard")

# =========================
# Load Data
# =========================

users_data = list(user_metrics.find())

movies_data = list(top_movies.find())

users_df = pd.DataFrame(users_data)

movies_df = pd.DataFrame(movies_data)

# =========================
# KPI METRICS
# =========================

total_users = len(users_df)

total_movies = len(movies_df)

total_ratings = users_df["rating_count"].sum() \
    if not users_df.empty else 0

avg_rating = round(
    users_df["avg_rating"].mean(),
    2
) if not users_df.empty else 0

# =========================
# KPI CARDS
# =========================

col1, col2, col3, col4 = st.columns(4)

col1.metric("Active Users", total_users)

col2.metric("Movies Rated", total_movies)

col3.metric("Total Ratings", total_ratings)

col4.metric("Average Rating", avg_rating)

st.divider()

# =========================
# TOP ACTIVE USERS
# =========================

st.subheader("🔥 Top Active Users")

if not users_df.empty:

    top_users = users_df.sort_values(
        by="rating_count",
        ascending=False
    ).head(10)

    st.dataframe(
        top_users[
            ["userId", "rating_count", "avg_rating"]
        ],
        use_container_width=True
    )

    st.bar_chart(
        top_users.set_index("userId")["rating_count"]
    )

# =========================
# TRENDING MOVIES
# =========================

st.subheader("🎥 Trending Movies")

if not movies_df.empty:

    top_movies_df = movies_df.sort_values(
        by="count",
        ascending=False
    ).head(10)

    st.dataframe(
        top_movies_df[
            ["movieId", "count"]
        ],
        use_container_width=True
    )

    st.bar_chart(
        top_movies_df.set_index("movieId")["count"]
    )

# =========================
# AUTO REFRESH INFO
# =========================

st.caption("Dashboard updates in realtime")

time.sleep(5)

st.rerun()