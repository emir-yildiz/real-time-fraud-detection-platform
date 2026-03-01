from datetime import datetime
import socket
import requests

from airflow import DAG
from airflow.operators.python import PythonOperator

def check_tcp(host: str, port: int, timeout: int = 5):
    s = socket.socket()
    s.settimeout(timeout)
    try:
        s.connect((host, port))
    finally:
        s.close()

def check_http(url: str, timeout: int = 10):
    r = requests.get(url, timeout=timeout)
    r.raise_for_status()
    return r.json() if "application/json" in r.headers.get("content-type", "") else r.text

with DAG(
    dag_id="fraud_platform_healthcheck",
    start_date=datetime(2026, 1, 1),
    schedule=None,  # manuel
    catchup=False,
    tags=["fraud", "healthcheck"],
) as dag:

    kafka_ok = PythonOperator(
        task_id="kafka_tcp_ok",
        python_callable=check_tcp,
        op_kwargs={"host": "kafka", "port": 29092},
    )

    schema_registry_ok = PythonOperator(
        task_id="schema_registry_ok",
        python_callable=check_http,
        op_kwargs={"url": "http://schema-registry:8081/"},
    )

    sink_ready = PythonOperator(
        task_id="sink_ready_ok",
        python_callable=check_http,
        op_kwargs={"url": "http://sink-service:8000/ready"},
    )

    sink_stats = PythonOperator(
        task_id="sink_stats_ok",
        python_callable=check_http,
        op_kwargs={"url": "http://sink-service:8000/stats"},
    )

    kafka_ok >> schema_registry_ok >> sink_ready >> sink_stats