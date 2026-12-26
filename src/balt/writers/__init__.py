"""Destination writers: Iceberg, Delta Lake, and flat files.

Each submodule imports its optional SDK directly, e.g.::

    from balt.writers.iceberg import write_iceberg
    from balt.writers.delta import write_delta
    from balt.writers.files import write_parquet

This package initializer stays pyarrow-only so importing ``balt.writers`` never
pulls an optional dependency (pyiceberg/deltalake live behind the ``iceberg`` and
``delta`` extras).
"""
