import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.sensors.python import PythonSensor

BASE_DIR = Path(__file__).resolve().parent.parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

from src.weapons_pipeline import PipelineConfig, run_pipeline_for_file

INPUT_DIR = BASE_DIR / 'data' / 'input'
OUTPUT_DIR = BASE_DIR / 'data' / 'output'
QUARANTINE_DIR = BASE_DIR / 'data' / 'quarantine'
PROCESSED_DIR = BASE_DIR / 'data' / 'processed'


def _find_latest_csv(**context):
    files = sorted(INPUT_DIR.glob('*.csv'), key=lambda p: p.stat().st_mtime)
    if not files:
        raise AirflowFailException('Sensor triggered but no CSV found in input folder')
    latest = str(files[-1])
    context['ti'].xcom_push(key='input_csv_path', value=latest)


def _input_folder_has_csv() -> bool:
    return any(INPUT_DIR.glob('*.csv'))


def _run_pipeline(**context):
    csv_path = context['ti'].xcom_pull(key='input_csv_path', task_ids='select_input_file')
    if not csv_path:
        raise AirflowFailException('No input file path found in XCom')

    config = PipelineConfig(
        input_dir=INPUT_DIR,
        output_dir=OUTPUT_DIR,
        quarantine_dir=QUARANTINE_DIR,
        processed_dir=PROCESSED_DIR,
        container_name='weapons-cleaned-data',
    )
    report = run_pipeline_for_file(csv_path, config)
    if report.get('status') != 'success':
        raise AirflowFailException(f"Pipeline failed: {report.get('error', 'unknown error')}")


with DAG(
    dag_id='weapons_realtime_pipeline',
    start_date=datetime(2026, 1, 1),
    schedule='@continuous',
    catchup=False,
    max_active_runs=1,
    default_args={
        'owner': 'student',
        'retries': 1,
        'retry_delay': timedelta(minutes=1),
    },
    tags=['lab', 'realtime', 'pandas', 'azure', 'UCLL'],
) as dag:
    wait_for_file = PythonSensor(
        task_id='wait_for_new_csv',
        python_callable=_input_folder_has_csv,
        poke_interval=5,
        timeout=24 * 60 * 60,
        mode='reschedule',
    )

    select_input_file = PythonOperator(
        task_id='select_input_file',
        python_callable=_find_latest_csv,
    )

    run_pipeline = PythonOperator(
        task_id='run_pipeline',
        python_callable=_run_pipeline,
    )

    wait_for_file >> select_input_file >> run_pipeline
