from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.utils.trigger_rule import TriggerRule as tr

from datetime import datetime
import random
import time


default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 8, 4, 0, 0),
}

connection_name = "goit_mysql_db_danyl"
table_name = "olympic_dataset.medal_counts_danyl"


def choose_medal():
    medal = random.choice(['Bronze', 'Silver', 'Gold'])
    print(f"Selected medal: {medal}")
    return medal


def branch_by_medal(ti):
    medal = ti.xcom_pull(task_ids='choose_medal')

    if medal == 'Bronze':
        return 'count_bronze'
    elif medal == 'Silver':
        return 'count_silver'
    else:
        return 'count_gold'


def delay_task():
    time.sleep(35)


with DAG(
    dag_id='danyl_hw_07',
    default_args=default_args,
    schedule=None,
    catchup=False,
    tags=['danyl', 'hw_07']
) as dag:

    create_table = SQLExecuteQueryOperator(
        task_id='create_table',
        conn_id=connection_name,
        sql=f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
            id INT AUTO_INCREMENT PRIMARY KEY,
            medal_type VARCHAR(10),
            count INT,
            created_at DATETIME
        );
        """
    )

    choose_medal_task = PythonOperator(
        task_id='choose_medal',
        python_callable=choose_medal
    )

    branch_task = BranchPythonOperator(
        task_id='branch_by_medal',
        python_callable=branch_by_medal
    )

    count_bronze = SQLExecuteQueryOperator(
        task_id='count_bronze',
        conn_id=connection_name,
        sql=f"""
        INSERT INTO {table_name} (medal_type, count, created_at)
        SELECT 
            'Bronze',
            COUNT(*),
            NOW()
        FROM olympic_dataset.athlete_event_results
        WHERE medal = 'Bronze';
        """
    )

    count_silver = SQLExecuteQueryOperator(
        task_id='count_silver',
        conn_id=connection_name,
        sql=f"""
        INSERT INTO {table_name} (medal_type, count, created_at)
        SELECT 
            'Silver',
            COUNT(*),
            NOW()
        FROM olympic_dataset.athlete_event_results
        WHERE medal = 'Silver';
        """
    )

    count_gold = SQLExecuteQueryOperator(
        task_id='count_gold',
        conn_id=connection_name,
        sql=f"""
        INSERT INTO {table_name} (medal_type, count, created_at)
        SELECT 
            'Gold',
            COUNT(*),
            NOW()
        FROM olympic_dataset.athlete_event_results
        WHERE medal = 'Gold';
        """
    )

    delay = PythonOperator(
        task_id='delay',
        python_callable=delay_task,
        trigger_rule=tr.ONE_SUCCESS
    )

    check_recent_record = SqlSensor(
        task_id='check_recent_record',
        conn_id=connection_name,
        sql=f"""
        SELECT 
            CASE 
                WHEN TIMESTAMPDIFF(
                    SECOND,
                    (SELECT MAX(created_at) FROM {table_name}),
                    NOW()
                ) <= 30
                THEN 1
                ELSE 0
            END;
        """,
        mode='poke',
        poke_interval=5,
        timeout=30
    )

    create_table >> choose_medal_task >> branch_task
    branch_task >> [count_bronze, count_silver, count_gold]
    [count_bronze, count_silver, count_gold] >> delay >> check_recent_record