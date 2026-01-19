# python
from typing import Optional, Dict
from fastapi import FastAPI, Body
from pydantic import BaseModel
import json
from subprocess import run, PIPE
import os
from dotenv import load_dotenv

app = FastAPI(title="Orders Summary API")

# Wczytanie zmiennych środowiskowych z pliku .env
load_dotenv()

# Domyślne dane zgodne z `dags/first_dag.py`
DEFAULT_DATA = '{"1001": 301.27, "1002": 433.21, "1003": 502.22}'

class OrdersPayload(BaseModel):
    orders: Optional[Dict[str, float]] = None

@app.post("/summary")
def summary(payload: OrdersPayload = Body(None)):
    """
    Oblicza sumę wartości zamówień.
    Jeśli nie podano `orders`, używa DEFAULT_DATA.
    Odpowiedź: {"total_order_value": <float>}
    """
    if payload and payload.orders:
        order_data = payload.orders
    else:
        order_data = json.loads(DEFAULT_DATA)

    total_order_value = sum(order_data.values())
    return {"total_order_value": round(total_order_value, 2)}

@app.post("/trigger_dag")
def trigger_dag(dag_id: str = "tutorial_taskflow_api"):
    """
    Endpoint do uruchamiania DAG-a w Airflow.
    Przyjmuje nazwę DAG-a (dag_id) jako parametr.
    Jeśli nie podano dag_id, uruchamia domyślnie tutorial_taskflow_api.
    Odpowiedź: {"status": "success" lub "error", "message": <str>}
    """
    try:
        # Uruchomienie polecenia Airflow CLI
        result = run(["airflow", "dags", "trigger", dag_id], stdout=PIPE, stderr=PIPE, text=True)

        if result.returncode == 0:
            return {"status": "success", "message": result.stdout.strip()}
        else:
            return {"status": "error", "message": result.stderr.strip()}
    except Exception as e:
        return {"status": "error", "message": str(e)}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=8000, reload=True)
