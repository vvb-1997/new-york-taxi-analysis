from airflow import DAG
from airflow.providers.papermill.operators.papermill import PapermillOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'generate_bronze_layer',
    default_args=default_args,
    description='Orchestrate Spark Iceberg Notebooks for bronze layer generation',
    schedule_interval=timedelta(days=1),
    start_date=datetime(2025, 1, 1),
    catchup=False,
) as dag:

    # This task runs the notebook.
    # Input: /opt/airflow/notebooks/ingest.ipynb
    # Output: /opt/airflow/notebooks/out/ingest_output.ipynb
    run_notebook_task = PapermillOperator(
        task_id='run_spark_notebook',
        input_nb='/opt/airflow/notebooks/ingest.ipynb',
        output_nb='/opt/airflow/notebooks/out/ingest_{{ ds }}.ipynb',
        parameters={
            'execution_date': '{{ ds }}',
            'kafka_topic': 'user_events'
        }
    )