from datetime import datetime, timedelta, timezone
import os
import subprocess
import sys
from airflow.sdk import DAG, task

SRC = '/opt/project/src'

def run_script(name, run_id):
    env = dict(os.environ, PIPELINE_RUN_ID=run_id)
    subprocess.run([sys.executable, f'{SRC}/{name}', run_id], check=True, env=env)

with DAG(
    dag_id='kafka_spark_orders_demo',
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    default_args={'retries': 2, 'retry_delay': timedelta(seconds=20)},
    tags=['kafka', 'pyspark', 'demo'],
) as dag:
    @task
    def publish_orders(**context):
        run_script('producer.py', context['run_id'])

    @task
    def process_orders(**context):
        run_id = context['run_id']
        subprocess.run([
            'spark-submit', '--master', 'local[2]',
            '--packages', 'org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0',
            f'{SRC}/spark_process.py', run_id
        ], check=True, env=dict(os.environ, PIPELINE_RUN_ID=run_id))

    @task
    def validate_orders(**context):
        run_script('validate.py', context['run_id'])

    @task
    def load_summary(**context):
        run_script('load_postgres.py', context['run_id'])

    publish_orders() >> process_orders() >> validate_orders() >> load_summary()
