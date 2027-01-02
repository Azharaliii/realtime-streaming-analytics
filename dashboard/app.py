import pandas as pd
import psycopg2
import streamlit as st

st.set_page_config(page_title="Sentiment Analytics", layout="wide")
st.title("Real-Time Streaming Analytics")


def query(sql):
    connection = psycopg2.connect(host="localhost", port=5432, database="analytics",
                                  user="admin", password="analytics123")
    try:
        with connection.cursor() as cursor:
            cursor.execute(sql)
            columns = [c[0] for c in cursor.description]
            return pd.DataFrame(cursor.fetchall(), columns=columns)
    finally:
        connection.close()


@st.fragment(run_every=10)
def dashboard():
    counts = query("SELECT sentiment, COUNT(*) AS posts FROM sentiment_results GROUP BY sentiment")
    if counts.empty:
        st.info("No data yet.")
        return

    totals = dict(zip(counts["sentiment"], counts["posts"]))
    total = int(counts["posts"].sum())

    columns = st.columns(4)
    columns[0].metric("Total posts", f"{total:,}")
    for column, name in zip(columns[1:], ["Positive", "Negative", "Neutral"]):
        value = int(totals.get(name, 0))
        column.metric(name, f"{value:,}", f"{value / total:.1%} of total", delta_color="off")

    st.subheader("Sentiment distribution")
    st.bar_chart(counts.set_index("sentiment"))

    st.subheader("Posts saved per minute")
    trend = query("""
        SELECT date_trunc('minute', created_at AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Karachi') AS minute,
               sentiment, COUNT(*) AS posts
        FROM sentiment_results
        GROUP BY 1, 2 ORDER BY 1
    """)
    st.line_chart(trend.pivot(index="minute", columns="sentiment", values="posts").fillna(0))

    st.subheader("Recent posts")
    st.dataframe(query("""
        SELECT username, text, sentiment, posted_at
        FROM sentiment_results
        ORDER BY created_at DESC LIMIT 20
    """), hide_index=True)


dashboard()