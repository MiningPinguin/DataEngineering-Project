from airflow import DAG # type: ignore
from airflow.providers.standard.operators.python import PythonOperator # type: ignore
from airflow.exceptions import AirflowException # type: ignore
from datetime import datetime
import pandas as pd
import logging
import sys
import os

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from src.validators.taxi_validator import TaxiDataValidator
from src.validators.taxi_backup_validator import TaxiDataBackupValidator
from src.processor.taxi_processor import TaxiDataProcessor
from src.writer.taxi_writer import TaxiDataWriter

FILE_PATH = "/tmp/yellow_taxi.parquet"
OUTPUT_PATH = "/tmp/processed.parquet"

log = logging.getLogger("airflow.task")


def reader():
    url = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2025-01.parquet"
    log.info(f"[READER] Starting download from: {url}")
    try:
        df = pd.read_parquet(url)
        log.info(f"[READER] Download successful | rows={len(df)} cols={len(df.columns)}")
        df.to_parquet(FILE_PATH)
        log.info(f"[READER] Data saved to {FILE_PATH}")
    except Exception as e:
        log.error(f"[READER] Failed to download or save data | reason={type(e).__name__}: {e}")
        raise AirflowException(f"[READER] Pipeline stopped: {e}") from e


def validator():
    log.info(f"[VALIDATOR] Reading data from {FILE_PATH}")
    try:
        df = pd.read_parquet(FILE_PATH)
        log.info(f"[VALIDATOR] Loaded data | rows={len(df)} cols={len(df.columns)}")

        taxi_validator = TaxiDataValidator()
        df = taxi_validator.validate(df)

        log.info(f"[VALIDATOR] Validation passed | rows_after={len(df)}")
        df.to_parquet(FILE_PATH)
        log.info(f"[VALIDATOR] Cleaned data saved to {FILE_PATH}")
    except ValueError as e:
        log.error(f"[VALIDATOR] Validation rule violated | reason={e}")
        raise AirflowException(f"[VALIDATOR] Pipeline stopped: {e}") from e
    except Exception as e:
        log.error(f"[VALIDATOR] Unexpected error during validation | reason={type(e).__name__}: {e}")
        raise AirflowException(f"[VALIDATOR] Pipeline stopped: {e}") from e


def processor():
    log.info(f"[PROCESSOR] Reading validated data from {FILE_PATH}")
    try:
        df = pd.read_parquet(FILE_PATH)
        log.info(f"[PROCESSOR] Loaded data | rows={len(df)} cols={len(df.columns)}")

        taxi_processor = TaxiDataProcessor()
        df = taxi_processor.process(df)
        log.info(f"[PROCESSOR] Processing complete | rows={len(df)} cols={len(df.columns)}")

        backup_validator = TaxiDataBackupValidator()
        backup_validator.validate(df)
        log.info("[PROCESSOR] Backup validation passed")

        df.to_parquet(OUTPUT_PATH)
        log.info(f"[PROCESSOR] Processed data saved to {OUTPUT_PATH}")
    except ValueError as e:
        log.error(f"[PROCESSOR] Backup validation failed | reason={e}")
        raise AirflowException(f"[PROCESSOR] Pipeline stopped: {e}") from e
    except Exception as e:
        log.error(f"[PROCESSOR] Unexpected error during processing | reason={type(e).__name__}: {e}")
        raise AirflowException(f"[PROCESSOR] Pipeline stopped: {e}") from e


def writer():
    log.info(f"[WRITER] Reading processed data from {OUTPUT_PATH}")
    try:
        df = pd.read_parquet(OUTPUT_PATH)
        log.info(f"[WRITER] Loaded data | rows={len(df)} cols={len(df.columns)}")

        connection_string = os.environ.get("AZURE_STORAGE_CONNECTION_STRING")
        if not connection_string:
            raise AirflowException("[WRITER] AZURE_STORAGE_CONNECTION_STRING is not set")

        taxi_writer = TaxiDataWriter(azure_connection_string=connection_string)
        taxi_writer.write(
            df=df,
            local_path="/tmp/final_output.parquet",
            blob_container="taxi-data",
            blob_name="yellow_taxi_2025_01.parquet"
        )
        log.info("[WRITER] Data written to local storage and Azure Blob successfully")
    except AirflowException:
        raise
    except Exception as e:
        log.error(f"[WRITER] Failed to write data | reason={type(e).__name__}: {e}")
        raise AirflowException(f"[WRITER] Pipeline stopped: {e}") from e


with DAG(
    dag_id="project_batch_processing",
    start_date=datetime(2026, 5, 10, 9, 0),
    schedule="@once",
    catchup=False,
    tags=["UCLL"],
) as dag:
    reader_task = PythonOperator(task_id="reader", python_callable=reader)
    validator_task = PythonOperator(task_id="validator", python_callable=validator)
    processor_task = PythonOperator(task_id="processor", python_callable=processor)
    writer_task = PythonOperator(task_id="writer", python_callable=writer)

    reader_task >> validator_task >> processor_task >> writer_task