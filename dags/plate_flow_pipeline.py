from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id='plate_flow_pipeline',
    start_date=datetime(2025, 8, 9), 
    schedule=timedelta(days=1), 
    catchup=False,
    tags=['plate_flow', 'multi-tenant'],
    default_args={
        'owner': 'airflow',
        'depends_on_past': False, 
        'email_on_failure': False, 
        'email_on_retry': False, 
        'retries': 1, 
        'retry_delay': timedelta(minutes=5)
    }
)as dag: 
    # Define the task to run the Silver layer processor 
    run_silver_processor = BashOperator(
        task_id='run_silver_layer_processor', 
        bash_command='python /opt/airflow/v2/scripts/silver_layer_processor.py'
    )

    run_gold_processor = BashOperator(
        task_id='run_gold_layer_processor', 
        bash_command='python /opt/airflow/v2/scripts/gold_layer_processor.py'
    )

    # gold should run only after silver 
    run_silver_processor >> run_gold_processor