from airflow import DAG # type: ignore
from airflow.operators.python import PythonOperator # type: ignore
from datetime import datetime

def say_hello():
  print("Hello from Airflow")

with DAG(
  dag_id="hello_airflow",
  start_date=datetime(2026, 1, 1),
  schedule=None,
  catchup=False,
  tags=["UCLL"],
) as dag:
  task = PythonOperator(
    task_id="say_hello",
    python_callable=say_hello
  )