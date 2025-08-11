from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

with DAG(
    dag_id="hello_word_dag", 
    start_date=datetime(2025, 1, 1),
    schedule=timedelta(days=1), 
    catchup=False,
    tags=['beginner'],
) as dag:
    greet_task = BashOperator(
        task_id='greet_task', 
        bash_command="echo 'Hello, World!'"
    )