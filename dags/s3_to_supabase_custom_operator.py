from airflow import DAG
from datetime import datetime
from airflow.operators.python import PythonOperator
from airflow.models import Variable
from operators.s3_to_postgres import S3ToPostgresOperator

default_args = {
    "owner": "airflow",
    "start_date": datetime(2022, 6, 1),
}

with DAG(
    dag_id="s3_to_supabase_custom_operator",
    default_args=default_args,
    catchup=False
) as dag: 

    load_to_supabase = S3ToPostgresOperator(
        task_id="load_to_supabase",
        s3_bucket=Variable.get("S3BucketName"),
        s3_key="my_csv_file.csv",
        table="my_table",
        postgres_conn_id="supabase",
        aws_conn_id="aws_default"
    )