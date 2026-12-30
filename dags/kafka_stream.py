from datetime import datetime
import json
import os
import time

from airflow import DAG
from airflow.operators.python import PythonOperator
from kafka import KafkaProducer
import requests

API_URL = "https://randomuser.me/api/"
BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "broker:29092")
TOPIC = "users_created"
POLL_INTERVAL = 60


def get_data():
    response = requests.get(API_URL, timeout=15)
    response.raise_for_status()
    return response.json()["results"][0]


def format_data(res):
    # Historical measurement starts after the HTTP response, during formatting.
    data = {"initial_timestamp": round(time.time() * 1000)}
    data["first_name"] = res["name"]["first"]
    data["last_name"] = res["name"]["last"]
    data["gender"] = res["gender"]
    location = res["location"]
    street = location["street"]
    data["address"] = (
        f"{street['number']} {street['name']}, {location['city']}, "
        f"{location['state']}, {location['country']}"
    )
    data["postcode"] = location["postcode"]
    data["email"] = res["email"]
    data["username"] = res["login"]["username"]
    data["dob"] = res["dob"]["date"]
    data["reg_date"] = res["registered"]["date"]
    data["phone"] = res["phone"]
    data["picture"] = res["picture"]["medium"]
    return data


def stream_data():
    producer = KafkaProducer(bootstrap_servers=[BROKER], max_block_ms=10000)

    try:
        while True:
            record = format_data(get_data())
            producer.send(TOPIC, json.dumps(record).encode("utf-8"))
            time.sleep(POLL_INTERVAL)
    finally:
        producer.close()


with DAG(
    "user-automation",
    default_args={"owner": "airflow", "start_date": datetime(2024, 3, 11)},
    schedule_interval="0 * * * *",
    catchup=False,
    max_active_runs=1,
) as dag:
    streaming_task = PythonOperator(
        task_id="stream_data_from_api",
        python_callable=stream_data,
    )
