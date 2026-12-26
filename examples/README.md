# Examples

Four copy-pastable pipelines over the same balt contract:

```text
ExtractWindow -> connector.extract(stream, window) -> as_batch_reader(spec, result) -> writer
```

| Example | What it proves | Install | Run |
| --- | --- | --- | --- |
| [`plain_python.py`](plain_python.py) | The whole contract with no orchestrator: bounded window → extract → batches → local Parquet written with pyarrow | `pip install "balt-etl[postgres]"` | `python examples/plain_python.py` |
| [`airflow/dags/balt_example.py`](airflow/dags/balt_example.py) | The window comes from `data_interval_start` / `data_interval_end` (never wall-clock time), split into extract + writer tasks on a `@daily` schedule | `pip install apache-airflow "balt-etl[postgres]"` | `AIRFLOW__CORE__DAGS_FOLDER=$PWD/examples/airflow/dags airflow dags test balt_postgres_daily 2026-01-01` |
| [`prefect/flow.py`](prefect/flow.py) | Same pipeline as a Prefect flow with a parameterized window | `pip install prefect "balt-etl[postgres]"` | `python examples/prefect/flow.py` |
| [`dagster/job.py`](dagster/job.py) | Same pipeline as a Dagster job: extract op wired into a writer op | `pip install dagster "balt-etl[postgres]"` | `dagster job execute -f examples/dagster/job.py -j balt_postgres_daily` |

## Common setup

Every example reads the same Postgres source from the local integration stack —
no cloud accounts, no API keys:

```bash
docker compose -f compose.integration.yaml up -d
export BALT_POSTGRES_DSN="host=localhost port=5432 user=postgres password=postgres dbname=postgres"
```

Seed the demo table once. All examples read `balt_data.events` over bounded
windows; the plain example's fixed `[2026-01-01 10:00, 12:00)` UTC window
returns three rows (the fourth is outside it):

```sql
CREATE SCHEMA IF NOT EXISTS balt_data;
CREATE TABLE IF NOT EXISTS balt_data.events (
    id bigint NOT NULL,
    event_date date NOT NULL,
    event_ts timestamptz NOT NULL,
    payload text
);
INSERT INTO balt_data.events (id, event_date, event_ts, payload) VALUES
  (1, DATE '2026-01-01', '2026-01-01 10:15:00+00', 'alpha'),
  (2, DATE '2026-01-01', '2026-01-01 10:45:00+00', 'beta'),
  (3, DATE '2026-01-01', '2026-01-01 11:30:00+00', 'gamma'),
  (4, DATE '2026-01-01', '2026-01-01 13:00:00+00', 'outside-window');
```

Load it with `psql "$BALT_POSTGRES_DSN"`, or straight from the compose
container:

```bash
docker exec -i balt-integration-postgres-1 psql -U postgres < seed.sql
```

### Airflow first run

```bash
airflow db migrate   # once, initialises the Airflow metadata database
AIRFLOW__CORE__DAGS_FOLDER=$PWD/examples/airflow/dags \
    airflow dags test balt_postgres_daily 2026-01-01
```

## Windows, never wall clock

- **Plain Python / Prefect / Dagster** — fixed illustrative windows, declared
  as constants at the top of each file (the Prefect ones are flow parameters).
- **Airflow** — the `ExtractWindow` is built from the run's
  `data_interval_start` / `data_interval_end`, so retries and backfills replay
  exactly the same bounds. The `KubernetesPodOperator` variant in
  [ARCHITECTURE.md](../ARCHITECTURE.md#airflow-on-kubernetes) passes the same
  two bounds as environment variables.

## Lakehouse sinks

The plain example writes local Parquet with pyarrow, and the orchestrator
examples load with `balt.writers.files.write_parquet`. For lakehouse
destinations install an extra and swap the writer only — the extract half never
changes:

```bash
pip install "balt-etl[iceberg]"   # balt.writers.iceberg.write_iceberg (Lakekeeper, UC, Glue)
pip install "balt-etl[delta]"     # balt.writers.delta.write_delta (delta-rs)
```

## Guardrails

`tests/test_examples.py` AST-checks every file here — Python 3.10 grammar,
orchestrator imports confined to their own folder, no wall-clock windows — and
executes the plain example against a mock connector. No orchestrator needs to
be installed for the test suite:

```bash
pytest -m "not integration" tests/test_examples.py
```
