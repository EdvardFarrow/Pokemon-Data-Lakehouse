from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta


default_args = {
    'owner': 'edvard',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}


with DAG(
    dag_id='pokemon_market_pipeline',
    default_args=default_args,
    description='End-to-end pipeline for Pokemon TCG prices',
    schedule_interval='@daily', 
    start_date=datetime(2026, 3, 20),
    catchup=False, 
    tags=['pokemon', 'dbt', 'lakehouse'],
) as dag:

    # Extract
    extract_prices = BashOperator(
        task_id='extract_prices_from_api',
        bash_command='python /opt/airflow/src/api_client.py'
    )
    
    wait_for_ingestion = BashOperator(
        task_id='wait_for_ingestion',
        bash_command='sleep 15'
    )

    # Transform
    dbt_run = BashOperator(
        task_id='dbt_run_marts',
        bash_command='dbt run --project-dir /opt/airflow/dbt_pokemon --profiles-dir /opt/airflow/dbt_pokemon'
    )

    # Data Quality Testing
    dbt_test = BashOperator(
        task_id='dbt_test_quality',
        bash_command='dbt test --project-dir /opt/airflow/dbt_pokemon --profiles-dir /opt/airflow/dbt_pokemon'
    )

    extract_prices >> wait_for_ingestion >> dbt_run >> dbt_test