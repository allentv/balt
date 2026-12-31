# Examples

Six copy-pastable pipelines over the same balt contract:

```text
ExtractWindow -> connector.extract(stream, window) -> as_batch_reader(spec, result) -> writer
```

| Example | What it proves | Install | Run |
| --- | --- | --- | --- |
| [`plain_python.py`](https://github.com/allentv/balt/blob/main/examples/plain_python.py) | The whole contract with no orchestrator: bounded window → extract → batches → local Parquet written with pyarrow | `pip install "balt-etl[postgres]"` | `python examples/plain_python.py` |
| [`airflow/dags/balt_example.py`](https://github.com/allentv/balt/blob/main/examples/airflow/dags/balt_example.py) | The window comes from `data_interval_start` / `data_interval_end` (never wall-clock time), split into extract + writer tasks on a `@daily` schedule | `pip install apache-airflow "balt-etl[postgres]"` | `AIRFLOW__CORE__DAGS_FOLDER=$PWD/examples/airflow/dags airflow dags test balt_postgres_daily 2026-01-01` |
| [`prefect/flow.py`](https://github.com/allentv/balt/blob/main/examples/prefect/flow.py) | Same pipeline as a Prefect flow with a parameterized window | `pip install prefect "balt-etl[postgres]"` | `python examples/prefect/flow.py` |
| [`dagster/job.py`](https://github.com/allentv/balt/blob/main/examples/dagster/job.py) | Same pipeline as a Dagster job: extract op wired into a writer op | `pip install dagster "balt-etl[postgres]"` | `dagster job execute -f examples/dagster/job.py -j balt_postgres_daily` |
| [`luigi/task.py`](https://github.com/allentv/balt/blob/main/examples/luigi/task.py) | Same pipeline as two Luigi tasks chained by `requires()`: window from task parameters with fixed ISO-8601 defaults, atomic `LocalTarget` outputs | `pip install luigi "balt-etl[postgres]"` | `python examples/luigi/task.py` |
| [`temporal/workflow.py`](https://github.com/allentv/balt/blob/main/examples/temporal/workflow.py) | The workflow/activity split: a deterministic Workflow taking the window as ISO-8601 string inputs (no I/O, no clock) scheduling one retry-safe Activity | `pip install temporalio "balt-etl[postgres]"` | `temporal server start-dev`, then `python examples/temporal/workflow.py` |

## Common setup

Every example reads the same Postgres source from the local integration stack —
no cloud accounts, no API keys:

```bash
docker compose -f integration.compose.yaml up -d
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

- **Plain Python / Prefect / Dagster / Luigi** — fixed illustrative windows,
  declared as constants at the top of each file (the Prefect ones are flow
  parameters, the Luigi ones task parameters).
- **Temporal** — the workflow receives `start` / `end` as ISO-8601 string
  inputs (e.g. bounds a schedule derived); workflow code never reads a clock,
  and the activity parses them into the `ExtractWindow`.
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

## Hosted Airflow platforms (Astronomer, Amazon MWAA, Google Cloud Composer)

There is no separate example for the hosted Airflow platforms: they run the
same DAG —
[`airflow/dags/balt_example.py`](https://github.com/allentv/balt/blob/main/examples/airflow/dags/balt_example.py) deploys as-is.
Only the plumbing around it differs:

- **Astronomer (Astro)** — Python packages (the same install line as above)
  go in the Astro project's `requirements.txt`, OS-level packages in
  `packages.txt`; the Astro CLI builds them into the Deployment image, and
  DAGs deploy with the project (`astro deploy`, or dag-only deploys).
- **Amazon MWAA** — Python dependencies come from a `requirements.txt` on
  Amazon S3 that the environment points at; secrets (here, the
  `BALT_POSTGRES_DSN` value) come from a secrets backend such as AWS Secrets
  Manager or AWS Systems Manager Parameter Store, or from environment
  variables.
- **Google Cloud Composer (Managed Service for Apache Airflow)** — PyPI
  packages are installed through the environment's configuration; DAGs live in
  the `/dags` folder of the environment's Cloud Storage bucket; secrets come
  from the Secret Manager backend (or environment variables).

In every case: install `balt-etl[postgres]` through the platform's package
mechanism, point `BALT_POSTGRES_DSN` at your warehouse via the platform's
secret or environment-variable mechanism, and change nothing in the DAG.

## Guardrails

`tests/test_examples.py` AST-checks every file here — Python 3.13 grammar,
orchestrator imports confined to their own folder, no wall-clock windows — and
executes the plain example against a mock connector. No orchestrator needs to
be installed for the test suite:

```bash
pytest -m "not integration" tests/test_examples.py
```
