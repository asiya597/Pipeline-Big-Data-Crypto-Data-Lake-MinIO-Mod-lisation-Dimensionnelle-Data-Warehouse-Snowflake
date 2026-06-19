from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "assia",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="crypto_pipeline_dag",
    default_args=default_args,
    start_date=datetime(2026, 6, 15),
    schedule="@daily",
    catchup=False,
) as dag:

    ingest_bronze = BashOperator(
        task_id="ingest_bronze",
        bash_command="""
        cd /opt/project &&
        python -m src.crypto_pipeline.ingestion
        """,
    )

    transform_silver = BashOperator(
        task_id="transform_silver",
        bash_command="""
        cd /opt/project &&
        python -m src.crypto_pipeline.transformation
        """,
    )

    build_gold_model = BashOperator(
        task_id="build_gold_model",
        bash_command="""
        cd /opt/project &&
        python -m src.crypto_pipeline.modeling
        """,
    )

    load_snowflake = BashOperator(
        task_id="load_snowflake",
        bash_command="""
        cd /opt/project &&
        python -m src.crypto_pipeline.snowflake_loader
        """,
    )

    ingest_bronze >> transform_silver >> build_gold_model >> load_snowflake