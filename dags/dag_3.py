from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime


def load_data(**kwargs):
    conf = kwargs['dag_run'].conf or {}
    print(f"Loading data from {conf.get('source')}")
    return {"loaded": True}


with DAG(
        dag_id="dag_3_load",
        start_date=datetime(2024, 1, 1),
        schedule=None,
        catchup=False,
) as dag:
    load = PythonOperator(
        task_id="load",
        python_callable=load_data,
    )

