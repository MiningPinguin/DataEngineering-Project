from airflow import DAG # type: ignore
from airflow.providers.standard.operators.python import PythonOperator # type: ignore
from datetime import datetime
import pandas as pd
import numpy as np
import os

RAW_PATH = "/tmp/raw_data.csv"
CLEAN_PATH = "/tmp/clean_data.csv"

def generate_data():
  # Generate a simple dataframe, for example students and their scores on 20 for data engineering but leave some NA values. 
  data = {
    "student": ["Alice", "Bob", "Charlie", "David", "Eva"],
    "score": [18, np.nan, 15, 12, np.nan]
  }

  df = pd.DataFrame(data)

  # Store this as a csv on the raw path

  df.to_csv(RAW_PATH, index=False)

  print("Raw data generated:")
  print(df)

def clean_data():
  df = pd.read_csv(RAW_PATH)

  #clean the generated csv and store this on the clean path (try experiment already with azure)
  mean_score = df["score"].mean()
  df["score"] = df["score"].fillna(mean_score)

  df.to_csv(CLEAN_PATH, index=False)

  print("Cleaned data saved:")
  print(df)

# Create a dag to run these tasks, try to let this task run at 30 april at 9 AM
with DAG(
  dag_id="student_scores_pipeline",
  start_date=datetime(2025, 4, 30, 9, 0),
  schedule="@once",
  catchup=False,
  tags=["UCLL"],
) as dag:
  generate_task = PythonOperator(
    task_id="generate_data",
    python_callable=generate_data
  )

  clean_task = PythonOperator(
    task_id="clean_data",
    python_callable=clean_data
  )

  # Task order
  generate_task >> clean_task