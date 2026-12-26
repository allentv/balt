"""Reusable contract test harness for BALT connectors.

Import this from connector test suites::

    from balt.testing import assert_connector_contract

    counts = assert_connector_contract(connector, window)  # rows per stream

Only pyarrow and the core contract are required; no destination SDKs.
"""

from balt.contracts import Connector, ExtractWindow, as_batch_reader

__all__ = ["assert_connector_contract"]


def assert_connector_contract(connector: Connector, window: ExtractWindow) -> dict[str, int]:
    """Validate ``connector`` against the BALT 0.1 contract; return rows per stream.

    Checks that:
    - ``connector.streams()`` is non-empty and stream names are unique;
    - every extracted ``pa.RecordBatch`` matches its ``StreamSpec.schema``
      (``check_metadata=False``);
    - zero-row windows still produce a valid reader whose schema is ``spec.schema``.
    """
    specs = connector.streams()
    if not specs:
        raise AssertionError(f"connector {connector.name!r} declares no streams")

    seen: set[str] = set()
    for spec in specs:
        if spec.name in seen:
            raise AssertionError(
                f"connector {connector.name!r} declares duplicate stream name {spec.name!r}"
            )
        seen.add(spec.name)

    counts: dict[str, int] = {}
    for spec in specs:
        reader = as_batch_reader(spec, connector.extract(spec.name, window))
        try:
            if not reader.schema.equals(spec.schema, check_metadata=False):
                raise AssertionError(
                    f"stream {spec.name!r}: reader schema does not match spec.schema\n"
                    f"  got:      {reader.schema}\n"
                    f"  expected: {spec.schema}"
                )
            rows = 0
            for batch in reader:
                if not batch.schema.equals(spec.schema, check_metadata=False):
                    raise AssertionError(
                        f"stream {spec.name!r}: batch schema does not match spec.schema\n"
                        f"  got:      {batch.schema}\n"
                        f"  expected: {spec.schema}"
                    )
                rows += batch.num_rows
            counts[spec.name] = rows
        finally:
            reader.close()
    return counts
