"""Captura Users, Products e Carts da FakeStore API em paralelo e grava no Postgres (camada bronze)."""
import json
import time

import pendulum
import requests
from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.python import get_current_context
from airflow.providers.postgres.hooks.postgres import PostgresHook

API = "https://fakestoreapi.com"
TZ = pendulum.timezone("America/Sao_Paulo")
HEADERS = {"User-Agent": "Mozilla/5.0 (calango-airflow)"}  # a API costuma bloquear o UA padrão


def _get(resource: str, attempts: int = 3):
    for i in range(1, attempts + 1):
        try:
            r = requests.get(f"{API}/{resource}", headers=HEADERS, timeout=30)
            r.raise_for_status()
            return r.json()
        except requests.RequestException:
            if i == attempts:
                raise
            time.sleep(2 * i)


def _extract_and_load(resource: str) -> dict:
    ctx = get_current_context()
    run_id = ctx["run_id"]
    sim = int(ctx["params"].get("simulated_seconds", 20))

    data = _get(resource)
    time.sleep(sim)  # simula tempo de processamento (para o teste de pico)

    hook = PostgresHook(postgres_conn_id="dw_postgres")
    table = f"bronze.raw_{resource}"
    hook.run(f"DELETE FROM {table} WHERE run_id = %s", parameters=(run_id,))  # idempotente
    hook.insert_rows(
        table=table,
        rows=[(run_id, json.dumps(rec)) for rec in data],
        target_fields=["run_id", "payload"],
    )
    # XCom: apenas metadados pequenos
    return {"resource": resource, "rows": len(data), "run_id": run_id}


@dag(
    dag_id="calango_marketplace_etl",
    start_date=pendulum.datetime(2025, 1, 1, tz=TZ),
    schedule="@daily",
    catchup=False,
    max_active_runs=10,
    params={"simulated_seconds": Param(20, type="integer", minimum=0)},
    default_args={"retries": 2, "retry_delay": pendulum.duration(seconds=10)},
    tags=["calango", "celery", "bronze"],
)
def calango_marketplace_etl():
    @task
    def extract_users() -> dict:
        return _extract_and_load("users")

    @task
    def extract_products() -> dict:
        return _extract_and_load("products")

    @task
    def extract_carts() -> dict:
        return _extract_and_load("carts")

    @task
    def summarize(users: dict, products: dict, carts: dict) -> dict:
        total = {r["resource"]: r["rows"] for r in (users, products, carts)}
        print(f"Carga concluída: {total}")
        return total

    # as 3 capturas são independentes => rodam em paralelo; dependências vêm das chamadas
    summarize(extract_users(), extract_products(), extract_carts())


calango_marketplace_etl()
