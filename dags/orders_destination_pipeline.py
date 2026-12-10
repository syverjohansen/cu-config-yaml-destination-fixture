from datetime import datetime
from pathlib import Path

import yaml
from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

CONFIG = yaml.safe_load((Path(__file__).parent / "config" / "destination.yaml").read_text())
if not isinstance(CONFIG, dict):
    raise ValueError("dags/config/destination.yaml must contain a mapping")
SOURCE_TABLE = CONFIG["source_table"]
DESTINATION_TABLE = CONFIG["destination_table"]

with DAG(
    dag_id="orders_destination_pipeline",
    description="Copy valid orders into a cleaned orders table",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
) as orders_destination_pipeline:
    check_source = SQLExecuteQueryOperator(
        task_id="check_source",
        conn_id="warehouse",
        sql=f"SELECT COUNT(*) FROM {SOURCE_TABLE}",
    )
    load_orders_clean = SQLExecuteQueryOperator(
        task_id="load_orders_clean",
        conn_id="warehouse",
        sql=(
            f"INSERT INTO {DESTINATION_TABLE} (order_id, customer_id, amount) "
            f"SELECT order_id, customer_id, amount FROM {SOURCE_TABLE} "
            "WHERE amount IS NOT NULL"
        ),
    )
    verify_destination = SQLExecuteQueryOperator(
        task_id="verify_destination",
        conn_id="warehouse",
        sql=f"SELECT COUNT(*) FROM {DESTINATION_TABLE}",
    )

    check_source >> load_orders_clean >> verify_destination
