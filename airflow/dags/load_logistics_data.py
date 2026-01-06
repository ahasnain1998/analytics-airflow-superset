from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import psycopg2
import csv
import os

BASE_PATH = "/opt/airflow/data/logistics"

DB_CONFIG = {
    "host": "postgres_analytics",
    "database": "analytics",
    "user": "analytics",
    "password": "analytics",
}


def get_conn():
    return psycopg2.connect(**DB_CONFIG)


def load_inventory():
    print("🚨 USING POSTGRES DAG 🚨")
    conn = get_conn()
    cur = conn.cursor()

    cur.execute("""
        CREATE TABLE IF NOT EXISTS fact_inventory (
            snapshot_date DATE,
            hub_id TEXT,
            item_id TEXT,
            opening_stock INTEGER,
            closing_stock INTEGER
        )
    """)

    with open(os.path.join(BASE_PATH, "inventory_snapshot.csv"), "r") as f:
        reader = csv.DictReader(f)
        rows = [
            (
                r["snapshot_date"],
                r["hub_id"],
                r["item_id"],
                int(r["opening_stock"]),
                int(r["closing_stock"]),
            )
            for r in reader
        ]

    cur.executemany("""
        INSERT INTO fact_inventory
        VALUES (%s, %s, %s, %s, %s)
    """, rows)

    conn.commit()
    cur.close()
    conn.close()


def load_orders():
    conn = get_conn()
    cur = conn.cursor()

    cur.execute("""
        CREATE TABLE IF NOT EXISTS fact_orders (
            order_id TEXT PRIMARY KEY,
            order_time TIMESTAMP,
            hub_id TEXT,
            item_id TEXT,
            quantity INTEGER
        )
    """)

    with open(os.path.join(BASE_PATH, "orders.csv"), "r") as f:
        reader = csv.DictReader(f)
        rows = [
            (
                r["order_id"],
                r["order_time"],
                r["hub_id"],
                r["item_id"],
                int(r["quantity"]),
            )
            for r in reader
        ]

    cur.executemany("""
        INSERT INTO fact_orders
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT DO NOTHING
    """, rows)

    conn.commit()
    cur.close()
    conn.close()


def load_deliveries():
    conn = get_conn()
    cur = conn.cursor()

    cur.execute("""
        CREATE TABLE IF NOT EXISTS fact_deliveries (
            order_id TEXT PRIMARY KEY,
            dispatch_time TIMESTAMP,
            delivery_time TIMESTAMP,
            promise_time TIMESTAMP,
            status TEXT
        )
    """)

    with open(os.path.join(BASE_PATH, "deliveries.csv"), "r") as f:
        reader = csv.DictReader(f)
        rows = [
            (
                r["order_id"],
                r["dispatch_time"],
                r["delivery_time"],
                r["promise_time"],
                r["status"],
            )
            for r in reader
        ]

    cur.executemany("""
        INSERT INTO fact_deliveries
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT DO NOTHING
    """, rows)

    conn.commit()
    cur.close()
    conn.close()


with DAG(
    dag_id="load_logistics_data",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
) as dag:

    load_inventory_task = PythonOperator(
        task_id="load_inventory",
        python_callable=load_inventory,
    )

    load_orders_task = PythonOperator(
        task_id="load_orders",
        python_callable=load_orders,
    )

    load_deliveries_task = PythonOperator(
        task_id="load_deliveries",
        python_callable=load_deliveries,
    )

    load_inventory_task >> load_orders_task >> load_deliveries_task
