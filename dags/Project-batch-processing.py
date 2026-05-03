from airflow import DAG # type: ignore
from airflow.providers.standard.operators.python import PythonOperator # type: ignore
from airflow.exceptions import AirflowException # type: ignore
from datetime import datetime
import pandas as pd
import sys
import os

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from src.validators.taxi_validator import TaxiDataValidator
from src.validators.taxi_backup_validator import TaxiDataBackupValidator
from src.processor.taxi_processor import TaxiDataProcessor
from src.writer.taxi_writer import TaxiDataWriter

FILE_PATH = "/tmp/yellow_taxi.parquet"
OUTPUT_PATH = "/tmp/processed.parquet"

def reader():
    url = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2025-01.parquet"
    try:
        df = pd.read_parquet(url)
        df.to_parquet(FILE_PATH)
    except Exception as e:
        raise AirflowException(f"[READER] Pipeline stopped: {e}") from e


def validator():
    try:
        df = pd.read_parquet(FILE_PATH)

        taxi_validator = TaxiDataValidator()
        df = taxi_validator.validate(df)

        df.to_parquet(FILE_PATH)
    except ValueError as e:
        raise AirflowException(f"[VALIDATOR] Pipeline stopped: {e}") from e
    except Exception as e:
        raise AirflowException(f"[VALIDATOR] Pipeline stopped: {e}") from e


def processor():
    try:
        df = pd.read_parquet(FILE_PATH)

        taxi_processor = TaxiDataProcessor()
        df = taxi_processor.process(df)

        backup_validator = TaxiDataBackupValidator()
        backup_validator.validate(df)

        df.to_parquet(OUTPUT_PATH)
    except ValueError as e:
        raise AirflowException(f"[PROCESSOR] Pipeline stopped: {e}") from e
    except Exception as e:
        raise AirflowException(f"[PROCESSOR] Pipeline stopped: {e}") from e


def writer():
    try:
        df = pd.read_parquet(OUTPUT_PATH)

        connection_string = os.environ.get("AZURE_STORAGE_CONNECTION_STRING")
        if not connection_string:
            raise AirflowException("[WRITER] AZURE_STORAGE_CONNECTION_STRING is not set")

        taxi_writer = TaxiDataWriter(azure_connection_string=connection_string)
        taxi_writer.write(
            df=df,
            local_path="/opt/airflow/data/output/final_output.parquet",
            blob_container="taxi-data",
            blob_name="yellow_taxi_2025_01.parquet"
        )
    except AirflowException:
        raise
    except Exception as e:
        raise AirflowException(f"[WRITER] Pipeline stopped: {e}") from e


with DAG(
    dag_id="project_batch_processing",
    start_date=datetime(2026, 5, 4),
    schedule="@hourly",
    catchup=False,
    tags=["UCLL"],
) as dag:
    reader_task = PythonOperator(task_id="reader", python_callable=reader)
    validator_task = PythonOperator(task_id="validator", python_callable=validator)
    processor_task = PythonOperator(task_id="processor", python_callable=processor)
    writer_task = PythonOperator(task_id="writer", python_callable=writer)

    reader_task >> validator_task >> processor_task >> writer_task