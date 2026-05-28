# Airflow EMR S3 Tables Iceberg Pipeline

This project is built from the code in the Notion page, "Getting started with AWS S3 table bucket and Apache Airflow".

It runs an Apache Airflow DAG that:

1. Converts the local Kaggle stock CSV into Parquet.
2. Uploads the Parquet file to S3.
3. Uploads the Spark loader script to S3.
4. Starts an EMR Spark cluster configured for Apache Iceberg and AWS S3 Tables.
5. Creates the `s3tablesbucket.data` namespace and `raw` table.
6. Loads the uploaded Parquet data into the S3 Tables Iceberg table.
7. Terminates the EMR cluster after the load step finishes.

## Source Data

Download the CSV from:

https://www.kaggle.com/datasets/jakewright/9000-tickers-of-stock-market-data-full-history

Place the CSV at:

```text
data/stock_details_5_years.csv
```

When running inside Airflow, mount this repository so the file is available at:

```text
/opt/airflow/data/stock_details_5_years.csv
```

## Project Layout

```text
dags/
  etl.py                  Airflow DAG
  config/
    emr.py                EMR cluster and Iceberg/S3 Tables Spark config
    spark_steps.py        EMR Spark SQL and spark-submit steps
jobs/
  load_to_iceberg.py      Spark job run by EMR
data/
  .gitkeep                Local place for the Kaggle CSV
```

## Configuration

Copy `.env.example` to `.env` and update the values for your AWS account:

```text
AWS_ACCOUNT_ID
S3_DATA_BUCKET
S3_LOG_BUCKET
S3_TABLE_BUCKET
EMR_EC2_SUBNET_ID
EMR_SERVICE_ROLE
EMR_JOB_FLOW_ROLE
```

The original Notion code used:

```text
arn:aws:s3tables:us-east-1:339713022320:bucket/airflow-stock-lakehouse
s3://airflow-stock-data
subnet-0363ad9b69928b8ad
```

Those defaults are preserved, but the project now reads them from environment variables so you can run it in your own AWS account.

## Airflow Requirements

Install the Python dependencies into your Airflow environment:

```bash
pip install -r requirements.txt
```

Your Airflow AWS connection, `aws_default` by default, must have permissions for:

```text
s3:PutObject
s3:GetObject
elasticmapreduce:RunJobFlow
elasticmapreduce:AddJobFlowSteps
elasticmapreduce:DescribeStep
elasticmapreduce:TerminateJobFlows
iam:PassRole
```

The EMR EC2 role also needs permission to read the uploaded S3 data and Spark job, write EMR logs, and access the S3 Tables bucket.

## Run

Start Airflow, enable the `etl` DAG, and trigger it manually.

The DAG is intentionally unscheduled because the Kaggle file is supplied locally.
