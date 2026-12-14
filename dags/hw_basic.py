from datetime import timedelta

import pendulum
import requests
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import BaseHook, Param, dag, get_current_context, task

from batch_common import (
    business_date, digest, infer_batches, read, replace_day, save,
    validate_predictions, validate_rows,
)


@dag(
    dag_id="hw_basic_batch_inference",
    start_date=pendulum.datetime(2026, 9, 1, tz="Europe/Moscow"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["homework", "basic"],
    params={
        "business_date": Param("2026-09-01", type="string", format="date"),
        "batch_size": Param(32, type="integer", minimum=1, maximum=1000),
    },
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=5),
        "execution_timeout": timedelta(minutes=2),
    },
)
def hw_basic_batch_inference():
    @task
    def extract():
        context = get_current_context()
        day = business_date(context["params"]["business_date"], context.get("data_interval_start"))
        host = BaseHook.get_connection("source_api").host.rstrip("/")
        response = requests.get(f"{host}/basic/{day}.json", timeout=10)
        response.raise_for_status()
        data = response.json()
        if data["business_date"] != day:
            raise ValueError("Source business_date does not match requested date")
        model_response = requests.get(f"{host}/models/v1.json", timeout=10)
        model_response.raise_for_status()
        return save({
            "business_date": day,
            "rows": data["rows"],
            "model": model_response.json(),
            "model_sha256": digest(model_response.content),
        })

    @task(retries=0)
    def infer(ref):
        data = read(ref)
        rows = validate_rows(data["rows"], data["business_date"])
        predictions = infer_batches(rows, data["model"], get_current_context()["params"]["batch_size"])
        validate_predictions(predictions, [row["customer_id"] for row in rows])
        return save({
            "business_date": data["business_date"],
            "model_version": "v1",
            "predictions": predictions,
            "model_sha256": data["model_sha256"],
        })

    @task
    def publish(ref):
        data = read(ref)
        conn = PostgresHook(postgres_conn_id="warehouse").get_conn()
        try:
            replace_day(conn, data["business_date"], data["model_version"], data["predictions"])
        finally:
            conn.close()
        return {
            "business_date": data["business_date"],
            "model_version": data["model_version"],
            "rows": len(data["predictions"]),
        }

    publish(infer(extract()))


hw_basic_batch_inference()
