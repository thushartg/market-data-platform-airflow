from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from datetime import datetime, timedelta

# Project paths
PROJECT_PATH = "/Users/thushartg/Documents/DataScience/Financial Markets Data Platform"
DBT_PATH     = f"{PROJECT_PATH}/de"
VENV_PYTHON  = f"{PROJECT_PATH}/venv/bin/python"

default_args = {
    "owner": "thushar",
    "retries": 1,                           # retry once if a task fails
    "retry_delay": timedelta(minutes=5),    # wait 5 mins before retrying
    "email_on_failure": False,
}

with DAG(
    dag_id="market_data_pipeline",
    description="Daily ingestion of stock and macro data, dbt transformation and testing",
    default_args=default_args,

    # Run every weekday at 6am
    # Cron format: minute hour day month day_of_week
    # 0 6 * * 1-5 = 6:00am Monday through Friday
    schedule="0 6 * * 1-5",

    start_date=datetime(2026, 6, 21),
    catchup=False,  # don't backfill missed runs
    tags=["market_data", "ingestion", "dbt"],
) as dag:

    # ── TASK 1: Ingest stock prices ──────────────────
    ingest_stocks = BashOperator(
        task_id="ingest_stocks",
        bash_command=f"{VENV_PYTHON} {PROJECT_PATH}/ingestion/ingest_stocks.py",
        env={
            "GOOGLE_APPLICATION_CREDENTIALS": f"{PROJECT_PATH}/keys/credentials.json"
        }
    )

    # ── TASK 2: Ingest macro indicators ─────────────
    ingest_fred = BashOperator(
        task_id="ingest_fred",
        bash_command=f"{VENV_PYTHON} {PROJECT_PATH}/ingestion/ingest_fred.py",
        env={
            "GOOGLE_APPLICATION_CREDENTIALS": f"{PROJECT_PATH}/keys/credentials.json",
            "FRED_API_KEY": "{{ var.value.fred_api_key }}"
        }
    )

    # ── TASK 3: Run dbt transformations ─────────────
    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"cd {DBT_PATH} && {PROJECT_PATH}/venv/bin/dbt run",
        env={
            "GOOGLE_APPLICATION_CREDENTIALS": f"{PROJECT_PATH}/keys/credentials.json"
        }
    )

    # ── TASK 4: Run dbt tests ────────────────────────
    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"cd {DBT_PATH} && {PROJECT_PATH}/venv/bin/dbt test",
        env={
            "GOOGLE_APPLICATION_CREDENTIALS": f"{PROJECT_PATH}/keys/credentials.json"
        }
    )

    # ── DEPENDENCIES ─────────────────────────────────
    # This defines the order tasks run in
    # >> means "then run"
    ingest_stocks >> ingest_fred >> dbt_run >> dbt_test