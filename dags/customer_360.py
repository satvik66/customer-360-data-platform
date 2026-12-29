"""Manual snapshot run. All tasks share C360_HOME and the same durable work directory."""

import os
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator

home = Path(os.environ.get("C360_HOME", Path(__file__).resolve().parents[1]))
with DAG(
    "customer_360",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=15)},
    tags=["retail", "dbt"],
) as dag:
    tasks = [
        BashOperator(
            task_id=stage,
            cwd=str(home),
            bash_command="bash run.sh " + stage,
            execution_timeout=timedelta(minutes=30),
        )
        for stage in ["transform", "load", "model", "report"]
    ]
    tasks[0] >> tasks[1] >> tasks[2] >> tasks[3]
