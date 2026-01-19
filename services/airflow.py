import json
from datetime import datetime
from xml.etree.ElementTree import indent

import requests
from requests.auth import HTTPBasicAuth


class AirflowTrigger:
    def __init__(self):
        self.base_url = "http://localhost:30080"
        self.auth = HTTPBasicAuth("api_user", "api_pass")

    def get_jwt_token(self):
        url = f"{self.base_url}/auth/token"
        resp = requests.post(
            auth=self.auth,
            url=url,
            json={"username": "admin", "password": "admin"},
            timeout=10,
        )

        if resp.status_code >= 400:
            raise RuntimeError(
                f"Login failed {resp.status_code}: {resp.text}"
            )

        return resp.json().get("access_token")

    def trigger(self, dag_id: str, params: dict | None = None, run_id: str | None = None):
        url = f"{self.base_url}/api/v1/dags/{dag_id}/dagRuns"
        payload = {"conf": params or {}}
        if run_id:
            payload["dag_run_id"] = run_id  # Airflow 2.8 API v1
        resp = requests.post(url, auth=self.auth, json=payload, timeout=10)

        if resp.status_code >= 400:
            raise RuntimeError(
                f"Trigger failed {resp.status_code}: {resp.text}"
            )

        return resp.json()

    def get_status(self, dag_id: str, run_id: str):
        url = f"{self.base_url}/api/v1/dags/{dag_id}/dagRuns/{run_id}"
        # token = self.get_jwt_token()

        resp = requests.get(url, auth=self.auth, timeout=10)

        if resp.status_code >= 400:
            raise RuntimeError(
                f"Status failed {resp.status_code}: {resp.text}"
            )

        return resp.json()


if __name__ == "__main__":
    airflow = AirflowTrigger()
    dag_id = "api_triggered_post_dag"
    for i in range(1, 3):
        custom_run_id = "AZ_RG_SPACEX_AAA" + datetime.now().isoformat()
        trigger_response = airflow.trigger(dag_id, params={"post_id": i}, run_id=custom_run_id)
        print("Triggered:",     json.dumps(trigger_response, indent = 4)
    )

        run_id = trigger_response["dag_run_id"]
        status = airflow.get_status(dag_id, run_id)
        print("Status:", status["state"])
