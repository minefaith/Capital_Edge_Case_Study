CapitalEdge Analytics — Airflow DAG
====================================
Orchestrates the nightly ETL pipeline on a weekday schedule:

    extract_market_data → transform_data → incremental_load

Schedule: 01:00 UTC Monday–Friday (markets close ~21:00 UTC Mon–Fri,
so data is always available by the time this runs).

No Azure dependencies — staging is local disk, database is PostgreSQL.

HOW TO USE
----------
1. Drop this file into your Airflow DAGs folder (usually ~/airflow/dags/).
2. Make sure your project root (the folder containing src/) is on PYTHONPATH,
   e.g. add this to airflow.cfg:
       [core]
       dags_folder = /path/to/your/project/dags
   and set:
       PYTHONPATH=/path/to/your/project
3. Confirm your .env file (or Airflow Variables/Connections) has the required
   credentials — see config.py for the full list.
4. In the Airflow UI, enable the DAG and trigger a manual run to test it.

DATABRICKS ALTERNATIVE
----------------------
If you are running this notebook on Databricks instead of a local Airflow
instance, skip this DAG entirely. Use Databricks Jobs (Workflows) to schedule
the notebook on the same Mon–Fri cadence — it achieves the same result without
needing a separate Airflow server.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator


# ── Default task settings ──────────────────────────────────────────────────────
default_args = {
    "owner": "capitaledge",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}


# ── Task callables ─────────────────────────────────────────────────────────────

def task_extract(**context):
    """
    STEP 1 — EXTRACT
    Calls Alpha Vantage for each configured ticker and saves raw JSON to disk.
    """
    from src.extract import extract_all
    paths = extract_all()
    print(f"[Extract] Done — {len(paths)} file(s) staged to disk")
    return paths


def task_transform(**context):
    """
    STEP 2 — TRANSFORM
    Reads the staged raw JSON files, cleans them (rename columns, cast types,
    drop bad rows), and writes the result as Parquet for the load step.
    """
    from src.transform import transform_run_date
    from src.stage import write_processed_parquet

    df = transform_run_date()
    out_path = write_processed_parquet(df)
    print(f"[Transform] Done — {len(df)} clean rows written to {out_path}")


def task_load(**context):
    """
    STEP 3 — LOAD (Incremental)
    Reads the processed Parquet, filters to only rows newer than the watermark,
    and upserts them into the PostgreSQL stock_prices table.
    """
    from src.load import load_main
    n = load_main()
    print(f"[Load] Done — {n} new row(s) loaded into PostgreSQL")


# ── DAG definition ─────────────────────────────────────────────────────────────
with DAG(
    dag_id="capitaledge_etl",
    default_args=default_args,
    description="Daily ETL: Alpha Vantage → local staging → PostgreSQL",
    schedule_interval="0 1 * * 1-5",   # 01:00 UTC, Monday–Friday
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["capitaledge", "etl", "finance"],
) as dag:

    extract = PythonOperator(
        task_id="extract_market_data",
        python_callable=task_extract,
    )

    transform = PythonOperator(
        task_id="transform_data",
        python_callable=task_transform,
    )

    load = PythonOperator(
        task_id="incremental_load",
        python_callable=task_load,
    )

    # Pipeline order: Extract → Transform → Load
    extract >> transform >> load