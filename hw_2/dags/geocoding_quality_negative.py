from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from src.dq_demo import seed_invalid_fixture, reject_invalid_fixture

with DAG('geocoding_quality_negative', start_date=datetime(2026, 1, 1), schedule=None, catchup=False, tags=['hw2', 'quality', 'negative-test']) as dag:
    seed = PythonOperator(task_id='seed_invalid_fixture', python_callable=seed_invalid_fixture)
    validate = PythonOperator(task_id='validate_and_fail_on_invalid_latitude', python_callable=reject_invalid_fixture)
    seed >> validate
