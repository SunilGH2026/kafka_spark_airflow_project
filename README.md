# Kafka + PySpark + Airflow orchestration demo test

**Local learning project, not production hardened.** Uses Python 3.11, Airflow 3.1.0, Spark 4.0.0, Kafka 4.0.0, PostgreSQL 16. All components run in Docker; Windows venv is optional for editing and local development.

## Prerequisites
- Windows with Docker Desktop running Linux containers (WSL2 backend)
- Docker Compose v2
- Recommended at least 8 GB RAM available to Docker; Spark downloads Kafka connector jars on first run, so internet is needed.
- Ports 8080 and 5432 available.

## Start (PowerShell, from this folder)
```powershell
docker compose up --build -d
docker compose logs -f airflow
```
Wait until Airflow standalone reports startup and credentials. Its generated admin password is logged on first initialization; you can also inspect the file with:
```powershell
docker compose exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated
```
Open http://localhost:8080 and sign in with the generated credentials. Trigger DAG **kafka_spark_orders_demo** manually. Follow task logs in the UI. Airflow's standalone mode initializes its own SQLite metadata DB in the persistent `airflowdata` volume. PostgreSQL is for the *business sales summary*, not Airflow metadata.

## Verify output
```powershell
docker compose exec postgres psql -U demo -d sales -c "SELECT run_id, product, order_count, total_sales FROM sales_summary ORDER BY run_id, product;"
```
Parquet files are in `output/<sha256-of-run-id-first-20-characters>/orders/`.

## Optional Windows Python venv
```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt
```
Airflow is intentionally NOT installed in the Windows venv. It runs inside Linux Docker.

## Reset
```powershell
docker compose down
```
To erase all stored state, including Kafka messages, Airflow metadata, and PostgreSQL records:
```powershell
docker compose down -v
```
Delete the `output` directory contents manually if you also want to remove Parquet data.

## DAG and retry behavior
`publish_orders -> process_orders -> validate_orders -> load_summary`.
Each DAG run has a unique `run_id` embedded in Kafka messages. Spark batch-reads the topic and filters to that run ID. This is a **bounded batch orchestration demo**, not a continuously running Structured Streaming query. Retries may republish events; Spark deduplicates by run and order ID, and PostgreSQL uses upserts.

## Troubleshooting
- Kafka startup: `docker compose logs kafka`
- Airflow startup: `docker compose logs airflow`
- If Spark fails to download Maven connector jars, verify internet access inside Docker and retry.
- Docker memory pressure: increase Docker Desktop/WSL2 available memory.
- If Airflow login credentials aren't in the file above, inspect `docker compose logs airflow`.

## References
- https://airflow.apache.org/docs/apache-airflow/3.1.0/howto/docker-compose/
- https://spark.apache.org/docs/4.0.0/streaming/structured-streaming-kafka-integration.html
