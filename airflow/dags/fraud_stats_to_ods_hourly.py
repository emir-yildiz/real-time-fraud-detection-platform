from datetime import datetime
import json
import os
import urllib.request

import psycopg2
from airflow import DAG
from airflow.operators.python import PythonOperator

ODS_HOST = os.getenv("ODS_HOST", "ods-postgres")
ODS_PORT = int(os.getenv("ODS_PORT", "5432"))
ODS_DB = os.getenv("ODS_DB", "ods")
ODS_USER = os.getenv("ODS_USER", "ods")
ODS_PASSWORD = os.getenv("ODS_PASSWORD", "ods")

SINK_STATS_URL = os.getenv("SINK_STATS_URL", "http://sink-service:8000/stats")

def fetch_json(url: str, timeout: int = 10) -> dict:
    req = urllib.request.Request(url, headers={"User-Agent": "airflow"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        body = resp.read().decode("utf-8")
        return json.loads(body)

def upsert_stats_to_ods():
    stats = fetch_json(SINK_STATS_URL)

    ts = datetime.utcnow().strftime("%Y%m%dT%H%M%SZ")  # senin snapshot formatınla aynı
    total_processed = int(stats.get("total_processed", 0))
    flagged = int(stats.get("flagged_transactions", 0))
    total_amount = float(stats.get("total_amount", 0.0))
    risk_distribution = stats.get("risk_distribution", {})

    conn = psycopg2.connect(
        host=ODS_HOST,
        port=ODS_PORT,
        dbname=ODS_DB,
        user=ODS_USER,
        password=ODS_PASSWORD,
    )
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO fraud_stats_snapshots
                  (timestamp_utc, total_processed, flagged_transactions, total_amount, risk_distribution)
                VALUES
                  (%s, %s, %s, %s, %s::jsonb)
                ON CONFLICT (timestamp_utc)
                DO UPDATE SET
                  total_processed = EXCLUDED.total_processed,
                  flagged_transactions = EXCLUDED.flagged_transactions,
                  total_amount = EXCLUDED.total_amount,
                  risk_distribution = EXCLUDED.risk_distribution,
                  created_at = NOW();
                """,
                (ts, total_processed, flagged, total_amount, json.dumps(risk_distribution, ensure_ascii=False)),
            )
    finally:
        conn.close()

    return {"inserted_timestamp_utc": ts, "stats": stats}

with DAG(
    dag_id="fraud_stats_to_ods_hourly",
    start_date=datetime(2026, 1, 1),
    schedule="0 * * * *",  # her saat başı
    catchup=False,
    tags=["fraud", "ods", "report"],
) as dag:
    PythonOperator(
        task_id="fetch_and_upsert_stats",
        python_callable=upsert_stats_to_ods,
    )