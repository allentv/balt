---
title: Quickstart
description: Install balt, extract GitHub issues to Parquet, then load the same stream into Iceberg.
---

# Quickstart

<section class="step">

## Install

```bash
pip install "balt-etl"
```

balt requires **Python 3.13 or newer** — verify `python -V` in your
environment (including the orchestrator's image) before installing.

The core install covers the 64 standard-library HTTP connectors plus the
Parquet, CSV, JSONL, and SQLite writers — no destination SDKs required.

</section>

<section class="step">

## GitHub to Parquet

The GitHub connector extracts the fixed-schema `issues` stream of one
repository over a bounded window; the files writer lands it as a
hive-partitioned Parquet dataset. Required environment variables:

| Variable | Purpose |
| --- | --- |
| `BALT_GITHUB_TOKEN` | Personal access token, sent as a Bearer token on every request |
| `BALT_GITHUB_REPOSITORY` | Repository to extract, as `owner/repo` |

Both may instead be passed to the constructor as `token=` or `repository=`;
a missing variable raises an error naming it.

```python
from datetime import UTC, datetime

from balt import ExtractWindow
from balt.connectors.github import GitHubConnector
from balt.writers.files import write_parquet

# Half-open window [start, end); both bounds must be timezone-aware UTC.
window = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=UTC),
    end=datetime(2026, 1, 2, tzinfo=UTC),
    partition_column="event_date",
)

connector = GitHubConnector()  # reads BALT_GITHUB_* from the environment
spec = connector.streams()[0]  # the fixed-schema "issues" stream

write_parquet(spec, connector.extract(spec.name, window), "out/issues")
```

`write_parquet` validates every batch against `spec.schema` before writing.
Because the `issues` stream declares `partition_by=("event_date",)`, the
output under `out/issues/` is hive-partitioned by date. The same signature
applies to `write_csv(spec, result, path)` and `write_jsonl(spec, result,
path)`.

</section>

<section class="step">

## Iceberg

Install the Iceberg extra, which brings pyiceberg:

```bash
pip install "balt-etl[iceberg]"
```

The extract half does not change — only the writer does. With the local
integration stack running (`docker compose -f integration.compose.yaml up -d`),
this loads the stream into a Lakekeeper REST catalog; the same call targets
Databricks Unity Catalog (`catalog_name="uc"`) or AWS Glue
(`catalog_name="glue"`) with a different `catalog_config`:

```python
from datetime import UTC, datetime

from balt import ExtractWindow
from balt.connectors.github import GitHubConnector
from balt.writers.iceberg import write_iceberg

window = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=UTC),
    end=datetime(2026, 1, 2, tzinfo=UTC),
    partition_column="event_date",
)

connector = GitHubConnector()
spec = connector.streams()[0]

write_iceberg(
    spec,
    connector.extract(spec.name, window),
    table="demo.issues",
    catalog_name="lakekeeper",  # the same code targets "uc" and "glue" too
    catalog_config={
        "type": "rest",
        "uri": "http://localhost:8181/catalog",
        "warehouse": "balt",
        "s3.vended-credentials-enabled": "true",
    },
)
```

Load modes (append, `overwrite_partition`, `merge`), partitioning, and other
catalog configs are documented per writer.

</section>

## Next steps

- [Connectors](/docs/connectors/overview) — how the contract works and what
  ships in the box.
- [ARCHITECTURE: Writers](/ARCHITECTURE#writers) — load modes, partitioning,
  catalog configs per writer.
- [Examples](/examples/README) — runnable pipelines for Airflow, Prefect,
  Dagster, Luigi, and Temporal.