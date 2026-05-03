# Project
### Start Airflow
Run the following command to start all services:
```bash
docker compose up -d
```
This will start the Airflow webserver, scheduler, and required services.

### Access the Airflow UI
Open your browser and go to:
```
http://localhost:8080
```
Log in with your credentials (default is usually `airflow` / `airflow` if unchanged).
## Part 1 – Batch Processing

### Run the Batch Processing DAG
1. In the Airflow UI, go to **DAGs** in the sidebar
2. Use **Filter by tag** and select `UCLL`
3. Locate the DAG named `project_batch_processing`

### Trigger the DAG
- Toggle the DAG **ON**
- Click the **Play** button to trigger a run manually

### Monitor Execution
- Click on the DAG name to open details
- Use:
  - **Graph View** to see task dependencies
  - **Grid View** to monitor task status
- Click on individual tasks to inspect logs

## Part 2 – Real-Time Processing

### Run the Real-Time Processing DAG
1. In the Airflow UI, go to **DAGs** in the sidebar
2. Use **Filter by tag** and select `UCLL`
3. Locate the DAG named `weapons_realtime_pipeline`

### Trigger the DAG
- Toggle the DAG **ON**
- Move file to process into `data/input`

