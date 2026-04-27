from airflow import DAG # type: ignore
from airflow.providers.standard.operators.python import PythonOperator # type: ignore
from datetime import datetime
import pandas as pd
import numpy as np

import sys
import os

from src.validators.taxi_validator import TaxiDataValidator
from src.validators.taxi_backup_validator import TaxiDataBackupValidator
from processor.taxi_processor import TaxiDataProcessor
from src.writer.taxi_writer import TaxiDataWriter

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

FILE_PATH = "/tmp/yellow_taxi.parquet"
OUTPUT_PATH = "/tmp/processed.parquet"

def reader():
  url = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2025-01.parquet"
  df = pd.read_parquet(url)
  df.to_parquet(FILE_PATH)

def validator():
    df = pd.read_parquet(FILE_PATH)

    validator = TaxiDataValidator()
    validator.validate(df)

    df.to_parquet(FILE_PATH)

def processor():
    df = pd.read_parquet(FILE_PATH)

    processor = TaxiDataProcessor()
    df = processor.process(df)

    df.to_parquet(OUTPUT_PATH)

def writer():
    df = pd.read_parquet(OUTPUT_PATH)

    writer = TaxiDataWriter(
        azure_connection_string="YOUR_AZURE_CONNECTION_STRING"
    )

    writer.write(
        df=df,
        local_path="/tmp/final_output.parquet",
        blob_container="taxi-data",
        blob_name="yellow_taxi_2025_01.parquet"
    )

with DAG(
  dag_id="project_batch_processing",
  start_date=datetime(2026, 5, 10, 9, 0), # Date of Defence
  schedule="@once",
  catchup=False,
  tags=["UCLL"],
) as dag:
  reader_task = PythonOperator(
    task_id="reader",
    python_callable=reader
  )

  validator_task = PythonOperator(
    task_id="validator",
    python_callable=validator
  )

  processor_task = PythonOperator(
    task_id="processor",
    python_callable=processor
  )

  writer_task = PythonOperator(
    task_id="writer",
    python_callable=writer
  )

  # Task order
  reader_task >> validator_task >> processor_task >> writer_task # type: ignore