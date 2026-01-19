from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator

# --- normalne funkcje ---
def task_1():
    print("Task 1 running")

def task_2():
    print("Task 2 running")
    # tutaj symulujemy błąd
    raise Exception("Task 2 failed! DAG stops here.")

def task_3():
    print("Task 3 running")

# --- DAG ---
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 0,  # brak automatycznego retry
}

with DAG(
    dag_id='stop_on_failure_dag',
    start_date=datetime(2026, 1, 16),
    schedule_interval=None,
    catchup=False,
    default_args=default_args,
) as dag:

    t1 = PythonOperator(
        task_id='task_1',
        python_callable=task_1
    )

    t2 = PythonOperator(
        task_id='task_2',
        python_callable=task_2
    )

    t3 = PythonOperator(
        task_id='task_3',
        python_callable=task_3
    )

    # --- kolejność ---
    t1 >> t2 >> t3
