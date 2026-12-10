"""Benergy Racing telemetry medallion pipeline: bronze -> silver -> gold.

Each task shells out to a pipeline script in the repository root, using the
interpreter that is running Airflow (the repo-local ``.venv`` locally, the
image Python inside Docker; both have the pipeline dependencies installed).
The scripts read and write objects in MinIO, with the endpoint taken from
``MINIO_ENDPOINT`` (``localhost:9000`` by default, ``minio:9000`` under Docker
Compose), so a running MinIO server with the ``bronze``/``silver``/``gold``
buckets is required.

The DAG is manual/triggered only (``schedule=None``) and runs one instance at
a time.
"""

import shlex
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator

REPO_DIR = Path(__file__).resolve().parent.parent

default_args = {
    "owner": "benergy",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


def _command(script: str) -> str:
    """Run a pipeline script from the repo root with Airflow's interpreter.

    The stage scripts live in ``<repo>/src`` on the host but are flattened to
    the image root (``/app``) at build time, so resolve whichever exists.
    """
    path = REPO_DIR / script
    if not path.exists():
        path = REPO_DIR / "src" / script
    return f"cd {shlex.quote(str(REPO_DIR))} && {shlex.quote(sys.executable)} {shlex.quote(str(path))}"


with DAG(
    dag_id="benergy_telemetry_pipeline",
    description="Benergy telemetry ETL: CSV -> bronze -> silver -> gold in MinIO",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["benergy", "telemetry", "medallion"],
) as dag:
    ingest_to_bronze = BashOperator(
        task_id="ingest_to_bronze",
        bash_command=_command("ingest_to_bronze.py"),
    )

    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        bash_command=_command("bronze_to_silver.py"),
    )

    silver_to_gold = BashOperator(
        task_id="silver_to_gold",
        bash_command=_command("silver_to_gold.py"),
    )

    ingest_to_bronze >> bronze_to_silver >> silver_to_gold
