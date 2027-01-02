"""Tests for balt's logging contract (OpenSpec change add-stdlib-logging):
silent-by-default import, the balt.* logger hierarchy, and the shared
load-record helper.
"""

from __future__ import annotations

import ast
import logging
import subprocess
import sys
import textwrap
from pathlib import Path
from typing import override

import balt
from balt._log import log_load_completed


def test_fresh_import_emits_nothing_and_touches_no_configuration() -> None:
    """Importing balt in a fresh interpreter configures no logging: no record
    is emitted and the root logger's handlers and level are unchanged."""
    script = textwrap.dedent(
        """
        import logging

        records: list[logging.LogRecord] = []

        class Capture(logging.Handler):
            def emit(self, record: logging.LogRecord) -> None:
                records.append(record)

        # The host configures its own capture first...
        host_handler = Capture()
        root = logging.root
        root.addHandler(host_handler)
        handlers_before = list(root.handlers)
        level_before = root.level

        # ...then imports balt. The import must not add/remove handlers,
        # set levels, or emit any record of its own.
        import balt  # noqa: F401

        assert list(root.handlers) == handlers_before, root.handlers
        assert root.level == level_before, root.level
        assert records == [], f"import emitted {len(records)} record(s)"

        # The package logger carries exactly one NullHandler and nothing else
        # balt added.
        balt_logger = logging.getLogger("balt")
        nulls = [h for h in balt_logger.handlers if isinstance(h, logging.NullHandler)]
        assert len(nulls) == 1, balt_logger.handlers
        print("OK")
        """
    )
    proc = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert proc.stdout.strip().endswith("OK")


def test_log_load_completed_emits_frozen_fields_from_balt_logger() -> None:
    """The shared helper emits one INFO record with the frozen field
    vocabulary, from a logger under the ``balt.`` hierarchy."""
    records: list[logging.LogRecord] = []

    class Capture(logging.Handler):
        @override
        def emit(self, record: logging.LogRecord) -> None:
            records.append(record)

    logger = logging.getLogger("balt.writers.files")
    logger.setLevel(logging.DEBUG)
    handler = Capture()
    logger.addHandler(handler)
    try:
        log_load_completed(
            logger, "events", "overwrite_partition", 40, 3, 1.25
        )
    finally:
        logger.removeHandler(handler)

    assert len(records) == 1
    record = records[0]
    assert record.levelno == logging.INFO
    assert record.name.startswith("balt.")
    message = record.getMessage()
    for field in (
        "relation=events",
        "mode=overwrite_partition",
        "rows=40",
        "batches=3",
        "seconds=",
    ):
        assert field in message, message


#: The identical two-statement extract-entry record every connector's
#: ``extract()`` must start with (spec: "Connectors log the extraction window
#: at entry"). The registry test below parses connector sources and asserts
#: these exact statements, so a scaffolded connector without them fails.
_ENTRY_GET_LOGGER = "logger = logging.getLogger(__name__)"
_ENTRY_LOG = 'logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)'


def test_every_connector_extract_starts_with_the_entry_record() -> None:
    """Every connector package's ``extract()`` begins with the identical
    two-statement INFO record (stream name + ``window.start``/``window.end``
    bounds), so a newly scaffolded connector without it fails the suite."""
    assert balt.__file__ is not None  # package always has a file
    registry = Path(balt.__file__).parent / "connectors"
    packages = sorted(
        path
        for path in registry.iterdir()
        if path.is_dir() and not path.name.startswith(("_", "."))
    )
    assert packages, f"no connector packages found under {registry}"

    for package in packages:
        module_path = package / "connector.py"
        assert module_path.is_file(), f"{package.name}: missing connector.py"
        source = module_path.read_text()
        tree = ast.parse(source, filename=str(module_path))
        extracts = [
            node
            for node in ast.walk(tree)
            if isinstance(node, ast.FunctionDef) and node.name == "extract"
        ]
        assert len(extracts) == 1, f"{module_path}: expected one extract(), found {len(extracts)}"

        body = extracts[0].body
        head = body[0]
        has_docstring = (
            isinstance(head, ast.Expr)
            and isinstance(head.value, ast.Constant)
            and isinstance(head.value.value, str)
        )
        statements = body[1:] if has_docstring else body
        assert len(statements) >= 2, f"{module_path}: extract() body too short"
        segment = [
            ast.get_source_segment(source, statements[0]),
            ast.get_source_segment(source, statements[1]),
        ]
        assert segment == [_ENTRY_GET_LOGGER, _ENTRY_LOG], (
            f"{module_path}: extract() must start with the two-statement entry "
            f"record (immediately after its docstring); got {segment!r}"
        )
