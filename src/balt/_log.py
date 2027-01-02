"""Shared log-record helpers.

One choke-point for the load lifecycle record so every writer emits the same
frozen field vocabulary (``relation=``, ``mode=``, ``rows=``, ``batches=``,
``seconds=``) and review has a single place to check the no-secrets rule:
callers pass scalar, non-credential fields only — never settings objects,
connection kwargs, or URIs.
"""

import logging

import pyarrow as pa

__all__ = ["log_load_completed", "table_counts"]


def log_load_completed(
    logger: logging.Logger,
    relation: str,
    mode: str,
    rows: int,
    batches: int,
    seconds: float,
) -> None:
    """Emit the INFO record for one completed load (lazy %-formatting)."""
    logger.info(
        "load completed relation=%s mode=%s rows=%d batches=%d seconds=%.3f",
        relation,
        mode,
        rows,
        batches,
        seconds,
    )


def table_counts(table: pa.Table) -> tuple[int, int]:
    """``(rows, batches)`` of a materialized load, from Arrow metadata alone.

    ``pa.Table.from_batches`` (what ``to_table`` builds) keeps every produced
    batch as one chunk — zero-row batches included — so the chunk count equals
    what a loop over the same batches would count, without a data pass.
    """
    batches = table.column(0).num_chunks if table.num_columns else 0
    return table.num_rows, batches
