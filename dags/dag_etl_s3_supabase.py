# Imports
from datetime import datetime
import pandas as pd
import os
import logging


from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.hooks.S3_hook import S3Hook
from airflow.models import Variable
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.task_group import TaskGroup




# function pour simuler un dataset (airbyte)

def _create_small_csv():
    pd.DataFrame({
        "first_name": ["Khalil", "Paul", "Alexandra", "Eric", "Hery"],
        "last_name" : ["SAYAH", "MERIEUX", "VENDEVILLE", "TABIOU", "RAKOTONDTARIMO"]
    }).to_csv('./data/jedha.csv', header=None, index=None)

# function pour uploader sur notre s3

def _upload_to_s3():
    # connexion s3
    s3_hook = S3Hook(aws_conn_id="aws_default")
    s3_hook.load_file(
        filename="./data/jedha.csv",
        key="jedha.csv",
        bucket_name=Variable.get("S3BucketName"),
        replace=True
    )



# function pour recuperer de mon s3 et transformation 
def _retrieve_from_s3(ti):

    s3_hook = S3Hook(aws_conn_id="aws_default")

    local_dir = "./data"
    

    filename = s3_hook.download_file(
        key="jedha.csv",
        bucket_name=Variable.get("S3BucketName"),
        local_path=local_dir
    )

    filename = filename.split("/")[-1]
    filename = filename.replace("***","airflow")
    logging.info(f"Extracted S3 {filename} 👍")

    ti.xcom_push(key="filename",value=filename)


def _data_transformation(ti):
    filename = ti.xcom_pull(task_ids="extract", key="filename")
    # transformation 
    df = pd.read_csv(f"./data/{filename}")
    df["presence"] = 1
    df.to_csv("./data/transformed_jedha.csv", header=None, index=None)
    

# Supabase
def _upload_to_supabase():
    postgress_hook = PostgresHook(postgres_conn_id="supabase")
    conn = postgress_hook.get_conn()
    cursor = conn.cursor()

    with open("./data/transformed_jedha.csv", "r") as f:
        cursor.copy_expert(
            """
            COPY jedha(first_name, last_name, presence)
            FROM STDIN
            WITH (FORMAT CSV)
            """, f
        )
    conn.commit()
    cursor.close()
    conn.close()



# DAG 
# simule -> upload s3 -> recupere s3 -> transformation -> Supabase
with DAG(dag_id="dag_etl_s3_supabase", start_date=datetime(2022, 1, 1), schedule_interval="@hourly",catchup=False) as dag:
    with TaskGroup(group_id="Airbyte") as airbyte:
        simulation = PythonOperator(task_id="simulation", python_callable=_create_small_csv)
        upload_s3 = PythonOperator(task_id="upload_s3", python_callable=_upload_to_s3)
        [simulation , upload_s3]
    extract = PythonOperator(task_id="extract", python_callable=_retrieve_from_s3)
    transform = PythonOperator(task_id="transform", python_callable=_data_transformation)
    load = PythonOperator(task_id="load", python_callable=_upload_to_supabase)
    airbyte >> extract >> transform >> load