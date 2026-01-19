cp_dag:
    kubectl cp ./dags airflow/$(kubectl get pod -l app=airflow-scheduler -n airflow -o jsonpath='{.items[0].metadata.name}'):/opt/airflow/dags/

list_dag:
    kubectl exec -it deploy/airflow-scheduler -n airflow -- airflow dags list