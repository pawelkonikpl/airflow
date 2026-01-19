from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from datetime import datetime


def extract_data(**kwargs):
    data = {"records": 100, "source": "api"}
    return data


with DAG(
        dag_id="dag_1_extract",
        start_date=datetime(2024, 1, 1),
        schedule=None,
        catchup=False,
) as dag:
    extract = PythonOperator(
        task_id="extract",
        python_callable=extract_data,
    )

    trigger_next = TriggerDagRunOperator(
        task_id="trigger_dag_2",
        trigger_dag_id="dag_2_transform",
        conf={"source": "dag_1", "records": "{{ti.xcom_pull(task_ids='extract')['records']}}"},
        wait_for_completion = True,  # czeka aż dag_2 się skończy
)

    extract >> trigger_next
