from datetime import datetime
import json
import os
import requests

from airflow import DAG
from airflow.operators.python import PythonOperator

OUTPUT_DIR = "/opt/airflow/logs/reports"  # airflow/logs içine düşer

def snapshot_stats():
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    r = requests.get("http://sink-service:8000/stats", timeout=10)
    r.raise_for_status()
    data = r.json()

    ts = datetime.utcnow().strftime("%Y%m%dT%H%M%SZ")
    path = os.path.join(OUTPUT_DIR, f"fraud_stats_{ts}.json")

    with open(path, "w", encoding="utf-8") as f:
        json.dump({"timestamp_utc": ts, **data}, f, ensure_ascii=False, indent=2)

    return path

with DAG(
    dag_id="fraud_stats_snapshot_hourly",
    start_date=datetime(2026, 1, 1),
    schedule="0 * * * *",  # her saat başı
    catchup=False,
    tags=["fraud", "report"],
) as dag:

    take_snapshot = PythonOperator(
        task_id="take_snapshot",
        python_callable=snapshot_stats,
    )

    take_snapshot