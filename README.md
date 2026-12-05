# Atividade 02 – Airflow Distribuído (Calango Investimentos)

Airflow 2.10.5 + CeleryExecutor (Postgres, Redis, Flower). DAG `calango_marketplace_etl` (TaskFlow API):
`extract_users`, `extract_products`, `extract_carts` em paralelo -> `summarize`. Dados em `calango_dw.bronze.raw_*`.

## Estrutura
- `docker-compose.yml` – base com worker escalável (sem `container_name` / sem porta publicada)
- `docker-compose.fixed.yml` – override que fixa 3 workers (etapa 1)
- `dags/calango_marketplace_etl.py` – pipeline
- `scripts/autoscaler.py` – autoscaling de 1 a 5 workers (fila Redis + Flower)

## Roteiro de execução

UI Airflow: `http://localhost:8080` (`airflow` / `airflow`) | UI Flower: `http://localhost:5555`

```bash
mkdir -p logs && docker compose up airflow-init
docker compose -f docker-compose.yml -f docker-compose.fixed.yml up -d      # 3 workers fixos
docker compose stop airflow-worker && docker compose rm -f airflow-worker   # destrói os workers
docker compose up -d --scale airflow-worker=5                               # dinâmico: 5 workers
docker compose up -d --no-recreate --scale airflow-worker=2                 # reduz p/ 2 sem derrubar o resto
docker compose up -d --scale airflow-worker=1                               # mínimo p/ o teste de pico
python3 scripts/autoscaler.py | tee logs/autoscaler.log                     # monitoramento de autoscaling