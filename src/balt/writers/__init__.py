"""Destination writers: Iceberg, Delta Lake, flat files, relational stores,
and cloud warehouses.

Each submodule imports its optional dependency directly, e.g.::

    from balt.writers.iceberg import write_iceberg
    from balt.writers.delta import write_delta
    from balt.writers.files import write_parquet
    from balt.writers.postgres import write_postgres
    from balt.writers.sqlite import write_sqlite
    from balt.writers.bigquery import write_bigquery
    from balt.writers.clickhouse import write_clickhouse
    from balt.writers.snowflake import write_snowflake

This package initializer stays pyarrow-only so importing ``balt.writers``
never pulls an optional dependency (pyiceberg/deltalake/psycopg/duckdb/...
live behind their extras and are imported lazily inside each write call;
``sqlite3`` is standard library). Relational writers follow SPEC 5.6-5.8;
the Snowflake, BigQuery, and ClickHouse writers follow SPEC 5.9-5.11.
"""
