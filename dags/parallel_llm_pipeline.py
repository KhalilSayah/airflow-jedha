from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime

def prepare_inputs():
    return {
        "a": "Explain AI simply",
        "b": "Explain AI technically",
        "c": "Give AI examples"
    }

def call_llm(prompt):
    # simulate LLM call
    return f"Response to: {prompt}"

def merge_results(ti):
    a = ti.xcom_pull(task_ids="llm_a")
    b = ti.xcom_pull(task_ids="llm_b")
    c = ti.xcom_pull(task_ids="llm_c")

    print("FINAL RESULT:")
    print(a, b, c)

with DAG(
    dag_id="parallel_llm_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule_interval="@hourly",
    catchup=False
) as dag:

    prep = PythonOperator(
        task_id="prepare",
        python_callable=prepare_inputs
    )

    llm_a = PythonOperator(
        task_id="llm_a",
        python_callable=lambda ti: call_llm(ti.xcom_pull(task_ids="prepare")["a"])
    )

    llm_b = PythonOperator(
        task_id="llm_b",
        python_callable=lambda ti: call_llm(ti.xcom_pull(task_ids="prepare")["b"])
    )

    llm_c = PythonOperator(
        task_id="llm_c",
        python_callable=lambda ti: call_llm(ti.xcom_pull(task_ids="prepare")["c"])
    )

    merge = PythonOperator(
        task_id="merge",
        python_callable=merge_results
    )

    prep >> [llm_a, llm_b, llm_c] >> merge