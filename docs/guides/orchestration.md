---
title: Running in orchestrators
description: Run balt pipelines in Airflow, Prefect, Dagster, Luigi, and Temporal with bounded windows and idempotent, partition-keyed loads.
---

# Running in orchestrators

balt has no server and no scheduler — the pipeline runs inside the
orchestrator you already have:

```text
ExtractWindow -> connector.extract(stream, window) -> as_batch_reader(spec, result) -> writer
```

The extract half never changes between orchestrators; only where the window
bounds come from and which writer you call.

## Windows, never wall clock

Every bound is derived from a declared `ExtractWindow` — never from
`datetime.now()` or an equivalent:

- **Airflow** — build the window from the run's `data_interval_start` and
  `data_interval_end`, so retries and backfills replay exactly the same
  bounds:

  ```python
  from balt import ExtractWindow

  window = ExtractWindow(
      start=data_interval_start,
      end=data_interval_end,
      partition_column="event_date",
  )
  ```

- **Temporal** — the workflow receives `start` / `end` as ISO-8601 string
  inputs (bounds a schedule derived); workflow code never reads a clock, and
  the activity parses them into the `ExtractWindow`.
- **Plain Python, Prefect, Dagster, Luigi** — windows are constants or
  declared parameters at the top of the file.

See [examples](/examples/README) for each pattern as a complete file.

## Airflow

Split the run into an extract task and a writer task on a `@daily` schedule;
the example DAG passes only the two interval bounds into the extraction. For
Kubernetes, the `KubernetesPodOperator` variant passes
`data_interval_start` / `data_interval_end` as environment variables into a
loader pod, and the pod's entrypoint builds the same `ExtractWindow` with no
Airflow dependency — the full code is in
[ARCHITECTURE: Airflow on Kubernetes](/ARCHITECTURE#airflow-on-kubernetes).

Hosted platforms — Astronomer, Amazon MWAA, Google Cloud Composer — run the
same DAG unchanged: install `balt-etl` through the platform's package
mechanism (Astro `requirements.txt`, MWAA `requirements.txt` on S3, Composer's
environment configuration), supply the source credentials through the
platform's secret or environment-variable mechanism, and change nothing in the
DAG.

## Idempotency

Loads default to `overwrite_partition` keyed on the window's partition column
(`partition_column="event_date"` in the examples): each run deletes exactly
the partitions present in its load and re-inserts them. Combined with bounded
windows, that means retries, reruns, and out-of-order backfills converge —
replay order does not matter.

## Other orchestrators

Each example is a complete file with its install line and run command, all in
[examples](/examples/README):

- **Prefect** — the same pipeline as a flow with a parameterized window.
- **Dagster** — extract op wired into a writer op as one job.
- **Luigi** — two tasks chained by `requires()`, window from task parameters
  with fixed ISO-8601 defaults.
- **Temporal** — deterministic workflow (no I/O, no clock) scheduling one
  retry-safe activity.

## Guardrails

- **Credentials never hardcoded** — environment variables (for example
  `BALT_GITHUB_TOKEN`) or explicit constructor arguments; a missing variable
  raises an error naming it.
- **Bounds are always declared** — every `ExtractWindow` bound comes from the
  orchestrator's interval or a declared constant, never wall-clock time.
- **Retries are safe** — windows are bounded and loads are keyed on the
  partition column, so a re-run of the same window overwrites the same
  partitions and converges.
- **Core stays orchestrator-free** — balt itself depends on neither Airflow
  nor any orchestrator; a containerized loader needs only the pipeline file
  and its environment.