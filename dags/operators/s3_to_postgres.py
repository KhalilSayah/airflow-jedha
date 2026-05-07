from airflow.models import BaseOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.postgres.hooks.postgres import PostgresHook
import tempfile
import os


class S3ToPostgresOperator(BaseOperator):
    """
    Custom operator to load data from S3 into Postgres (Supabase compatible)
    """

    def __init__(
        self,
        s3_bucket,
        s3_key,
        postgres_conn_id,
        table,
        aws_conn_id="aws_default",
        **kwargs
    ):
        super().__init__(**kwargs)
        self.s3_bucket = s3_bucket
        self.s3_key = s3_key
        self.postgres_conn_id = postgres_conn_id
        self.table = table
        self.aws_conn_id = aws_conn_id

    def execute(self, context):
        self.log.info("Starting S3 → Postgres load")

        

        s3 = S3Hook(aws_conn_id=self.aws_conn_id)

        tmp_dir = tempfile.mkdtemp()

        self.log.info(f"Downloading s3://{self.s3_bucket}/{self.s3_key}")

        file_path = s3.download_file(
            key=self.s3_key,
            bucket_name=self.s3_bucket,
            local_path=tmp_dir
        )


        pg = PostgresHook(postgres_conn_id=self.postgres_conn_id)
        conn = pg.get_conn()
        cursor = conn.cursor()

        with open(file_path, "r") as f:
            cursor.copy_expert(
                f"""
                COPY {self.table}
                FROM STDIN
                WITH (FORMAT CSV)
                """,
                f
            )

        conn.commit()
        cursor.close()
        conn.close()

        self.log.info("Load completed successfully")