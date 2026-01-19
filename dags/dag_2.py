from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from datetime import datetime


def transform_data(**kwargs):
    conf = kwargs['dag_run'].conf or {}
    records = conf.get('records', 0)
    print(f"Transforming {records} records")
    return {"transformed": records, "status": "ok"}


with DAG(
        dag_id="dag_2_transform",
        start_date=datetime(2024, 1, 1),
        schedule=None,
        catchup=False,
) as dag:
    transform = PythonOperator(
        task_id="transform",
        python_callable=transform_data,
    )

    trigger_next = TriggerDagRunOperator(
        task_id="trigger_dag_3",
        trigger_dag_id="dag_3_load",
        conf={"source": "dag_2"},
        wait_for_completion=True,
    )

    transform >> trigger_next