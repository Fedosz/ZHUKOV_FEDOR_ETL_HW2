from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import pandas as pd

def transform():
    data = pd.read_csv("/opt/airflow/data/data.csv")
    data = data[data["out/in"] == "In"]

    data["noted_date"] = pd.to_datetime(data["noted_date"], format="%d-%m-%Y %H:%M").dt.date

    p5 = data["temp"].quantile(0.05)
    p95 = data["temp"].quantile(0.95)
    data = data[(data["temp"] >= p5) & (data["temp"] <= p95)]

    data.to_csv("/opt/airflow/data/clean_data.csv")
    data.sort_values("temp", ascending=False).head(5).to_csv("/opt/airflow/data/top_5_hot.csv")
    data.sort_values("temp", ascending=True).head(5).to_csv("/opt/airflow/data/top_5_cold.csv")


with DAG(
    dag_id="transform",
    start_date=datetime(2026, 1, 1),
    schedule_interval=None,
    catchup=False,
) as dag:
    PythonOperator(
        task_id="transform",
        python_callable=transform,
    )
