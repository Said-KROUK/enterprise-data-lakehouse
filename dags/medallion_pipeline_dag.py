# =============================================================================
# Airflow DAG - Orchestration du Pipeline Medallion (Bronze -> Silver -> Gold)
# =============================================================================

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

# Configuration des arguments par défaut du DAG
default_args = {
    'owner': 'data_engineer',
    'depends_on_past': False,
    'start_date': datetime(2026, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

# Définition du DAG Airflow
with DAG(
    dag_id='medallion_pipeline_dag',
    default_args=default_args,
    description='Pipeline ETL Automatisé Medallion (Bronze -> Silver -> Gold)',
    schedule_interval='@daily',
    catchup=False,
    tags=['lakehouse', 'pyspark', 'delta_lake', 'medallion']
) as dag:

    # 1. Tâche Ingestion Bronze (PostgreSQL -> Delta Bronze)
    task_bronze = BashOperator(
        task_id='ingest_bronze',
        bash_command='docker exec spark-master spark-submit --packages org.postgresql:postgresql:42.6.0,io.delta:delta-spark_2.12:3.1.0 /opt/spark_jobs/ingest_bronze.py'
    )

    # 2. Tâche Transformation Silver (Delta Bronze -> Delta Silver)
    task_silver = BashOperator(
        task_id='transform_silver',
        bash_command='docker exec spark-master spark-submit --packages io.delta:delta-spark_2.12:3.1.0 /opt/spark_jobs/transform_silver.py'
    )

    # 3. Tâche Agrégation Gold (Delta Silver -> Delta Gold)
    task_gold = BashOperator(
        task_id='transform_gold',
        bash_command='docker exec spark-master spark-submit --packages io.delta:delta-spark_2.12:3.1.0 /opt/spark_jobs/transform_gold.py'
    )

    # Séquencement strict des tâches : Bronze >> Silver >> Gold
    task_bronze >> task_silver >> task_gold