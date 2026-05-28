from __future__ import annotations

import os
import tempfile
from datetime import datetime
from pathlib import Path

import pandas as pd
from airflow.decorators import dag, task
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.operators.emr import (
    EmrAddStepsOperator,
    EmrCreateJobFlowOperator,
    EmrTerminateJobFlowOperator,
)
from airflow.providers.amazon.aws.sensors.emr import EmrStepSensor
from airflow.utils.trigger_rule import TriggerRule

from config.emr import CLUSTER_CONFIG
from config.spark_steps import STEPS

AWS_CONN_ID = os.getenv("AWS_CONN_ID", "aws_default")
S3_DATA_BUCKET = os.getenv("S3_DATA_BUCKET", "airflow-stock-data")
LOCAL_CSV_PATH = os.getenv("LOCAL_CSV_PATH", "/opt/airflow/data/stock_details_5_years.csv")
SPARK_JOB_LOCAL_PATH = os.getenv("SPARK_JOB_LOCAL_PATH", "/opt/airflow/jobs/load_to_iceberg.py")
SPARK_JOB_S3_KEY = os.getenv("SPARK_JOB_S3_KEY", "scripts/load_to_iceberg.py")


@dag(
    dag_id="etl",
    description="Load stock CSV data into an AWS S3 Tables Iceberg table with EMR and Airflow.",
    start_date=datetime(2024, 12, 1),
    schedule=None,
    catchup=False,
    tags=["aws", "emr", "s3-tables", "iceberg"],
)
def etl() -> None:
    @task(task_id="upload_spark_job")
    def upload_spark_job() -> str:
        local_path = Path(SPARK_JOB_LOCAL_PATH)
        if not local_path.exists():
            raise FileNotFoundError(f"Spark job not found: {local_path}")

        hook = S3Hook(aws_conn_id=AWS_CONN_ID)
        hook.load_file(
            filename=str(local_path),
            key=SPARK_JOB_S3_KEY,
            bucket_name=S3_DATA_BUCKET,
            replace=True,
        )
        return f"s3://{S3_DATA_BUCKET}/{SPARK_JOB_S3_KEY}"

    @task(task_id="local_to_s3")
    def local_to_s3() -> str:
        csv_path = Path(LOCAL_CSV_PATH)
        if not csv_path.exists():
            raise FileNotFoundError(
                f"CSV not found: {csv_path}. Download it from the Kaggle dataset linked in README.md."
            )

        with tempfile.TemporaryDirectory() as tmp_dir:
            parquet_path = Path(tmp_dir) / "stock_details_5_years.parquet"
            pd.read_csv(csv_path).to_parquet(parquet_path, index=False)

            key = f"raw/stock_details_5_years/{datetime.utcnow():%Y%m%dT%H%M%S}/stock_details_5_years.parquet"
            hook = S3Hook(aws_conn_id=AWS_CONN_ID)
            hook.load_file(
                filename=str(parquet_path),
                key=key,
                bucket_name=S3_DATA_BUCKET,
                replace=True,
            )

        return f"s3://{S3_DATA_BUCKET}/{key}"

    create_cluster = EmrCreateJobFlowOperator(
        task_id="create_cluster",
        aws_conn_id=AWS_CONN_ID,
        job_flow_overrides=CLUSTER_CONFIG,
    )

    add_steps = EmrAddStepsOperator(
        task_id="add_steps",
        aws_conn_id=AWS_CONN_ID,
        job_flow_id="{{ task_instance.xcom_pull(task_ids='create_cluster', key='return_value') }}",
        steps=STEPS,
    )

    watch_load_step = EmrStepSensor(
        task_id="watch_load_step",
        aws_conn_id=AWS_CONN_ID,
        job_flow_id="{{ task_instance.xcom_pull(task_ids='create_cluster', key='return_value') }}",
        step_id="{{ task_instance.xcom_pull(task_ids='add_steps', key='return_value')[-1] }}",
    )

    terminate_cluster = EmrTerminateJobFlowOperator(
        task_id="terminate_cluster",
        aws_conn_id=AWS_CONN_ID,
        job_flow_id="{{ task_instance.xcom_pull(task_ids='create_cluster', key='return_value') }}",
        trigger_rule=TriggerRule.ALL_DONE,
    )

    [upload_spark_job(), local_to_s3()] >> create_cluster >> add_steps >> watch_load_step >> terminate_cluster


etl()
