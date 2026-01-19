from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from datetime import datetime
import requests

@dag(
    start_date=datetime(2026, 1, 16),
    schedule_interval=None,
    catchup=False,
    tags=["example", "api", "manual"]
)
def api_triggered_post_dag():

    @task
    def fetch_post():
        """Pobiera dane pojedynczego postu po ID z parametru DAG Run"""
        context = get_current_context()
        post_id = context["dag_run"].conf.get("post_id", 1)
        url = f"https://jsonplaceholder.typicode.com/posts/{post_id}"
        response = requests.get(url)
        response.raise_for_status()
        data = response.json()
        print(f"Pobrano post {post_id}: {data}")
        return data

    @task
    def process_post(post):
        processed = {
            "id": post.get("id"),
            "title_length": len(post.get("title", "")),
            "body_words": len(post.get("body", "").split())
        }
        print("Przetworzony post:", processed)
        return processed

    post = fetch_post()
    process_post(post)

dag_instance = api_triggered_post_dag()
