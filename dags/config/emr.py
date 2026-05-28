# emr.py
from __future__ import annotations

import os
from typing import Any

AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
AWS_ACCOUNT_ID = os.getenv("AWS_ACCOUNT_ID", "339713022320")
S3_TABLE_BUCKET = os.getenv("S3_TABLE_BUCKET", "airflow-stock-lakehouse")
S3_LOG_BUCKET = os.getenv("S3_LOG_BUCKET", "airflow-stock-data")
EMR_EC2_SUBNET_ID = os.getenv("EMR_EC2_SUBNET_ID", "subnet-0363ad9b69928b8ad")
EMR_SERVICE_ROLE = os.getenv("EMR_SERVICE_ROLE", "EMR_DefaultRole")
EMR_JOB_FLOW_ROLE = os.getenv("EMR_JOB_FLOW_ROLE", "EMR_EC2_DefaultRole")

SPARK_CONFIG = [
    {
        "Classification": "iceberg-defaults",
        "Properties": {
            "iceberg.enabled": "true"
        }
    },
    {
        "Classification": "spark-defaults",
        "Properties": {
            "spark.jars.packages": "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1,software.amazon.s3tables:s3-tables-catalog-for-iceberg:0.1.0",
            "spark.sql.catalog.s3tablesbucket": "org.apache.iceberg.spark.SparkCatalog",
            "spark.sql.catalog.s3tablesbucket.catalog-impl": "software.amazon.s3tables.iceberg.S3TablesCatalog",
            "spark.sql.catalog.s3tablesbucket.warehouse": f"arn:aws:s3tables:{AWS_REGION}:{AWS_ACCOUNT_ID}:bucket/{S3_TABLE_BUCKET}",
            "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
        }
    }
]

CLUSTER_CONFIG: dict[str, Any] = {
    "Name": "Spark Iceberg Cluster",
    "ReleaseLabel": "emr-7.5.0",
    "LogUri": f"s3://{S3_LOG_BUCKET}",
    "Applications": [{"Name": "Spark"}],
    "Instances": {
        "InstanceGroups": [
            {
                "Name": "Primary node",
                "Market": "ON_DEMAND",
                "InstanceRole": "MASTER",
                "InstanceType": "m5.xlarge",
                "InstanceCount": 1,
            },
        ],
        "KeepJobFlowAliveWhenNoSteps": True,
        "TerminationProtected": False,
        "Ec2SubnetId": EMR_EC2_SUBNET_ID,
    },
    "Configurations": SPARK_CONFIG,
    "ServiceRole": EMR_SERVICE_ROLE,
    "JobFlowRole": EMR_JOB_FLOW_ROLE,
    "VisibleToAllUsers": True,
}
