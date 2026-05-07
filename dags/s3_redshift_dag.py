from datetime import datetime

import pandas as pd 
from airflow import DAG
from airflow.hooks.S3_hook import S3Hook
from airflow.models import Variable
from airflow.operators.python_operator import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook



default_args = {
    "owner": "airflow",
    "start_date": datetime(2022, 6, 1),
}


def _create_small_csv():
    """Creates a small CSV and saves it to `/tmp/my_csv_file.csv`.
    """
    pd.DataFrame({
        "first_name": ["Dark", "Dark"],
        "last_name": ["Vador", "Maul"]
    }).to_csv("/tmp/my_csv_file.csv", header=None, index=False)


def _upload_to_s3(ti):
    """Uploads our `/tmp/my_csv_file.csv` to s3 using hooks.
    """
    s3_hook = S3Hook(aws_conn_id="aws_default")
    s3_hook.load_file(
        filename="/tmp/my_csv_file.csv",
        key="my_csv_file.csv",
        bucket_name=Variable.get("S3BucketName"),
        replace=True
    )

def _create_table():
    hook = PostgresHook(postgres_conn_id="supabase")
    conn = hook.get_conn()
    cursor = conn.cursor()

    cursor.execute("""
        CREATE TABLE IF NOT EXISTS my_table (
            first_name TEXT,
            last_name TEXT
        );
    """)

    conn.commit()
    cursor.close()
    conn.close()

def _load_csv_to_supabase():
    hook = PostgresHook(postgres_conn_id="supabase")
    conn = hook.get_conn()
    cursor = conn.cursor()

    with open("/tmp/my_csv_file.csv", "r") as f:
        cursor.copy_expert(
            """
            COPY my_table(first_name, last_name)
            FROM STDIN
            WITH (FORMAT CSV)
            """,
            f
        )

    conn.commit()
    cursor.close()
    conn.close()


with DAG(dag_id="s3_redshift_dag", default_args=default_args, catchup=False) as dag:
    create_small_csv = PythonOperator(task_id="create_small_csv", python_callable=_create_small_csv)

    upload_to_s3 = PythonOperator(task_id="upload_to_s3", python_callable=_upload_to_s3)

    create_table = PythonOperator(
        task_id="create_table",
        python_callable=_create_table
    )

    load_to_supabase = PythonOperator(
        task_id="load_to_supabase",
        python_callable=_load_csv_to_supabase
    )

    create_small_csv >> create_table >> load_to_supabase
