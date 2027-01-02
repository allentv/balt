"""AST wall-clock scan behind SPEC 3.3 (extraction bounds come from the window).

Behavioral proof ("no wall-clock was read") cannot run offline for 89
connectors, so the guard walks every connector's ``extract()`` body for
calls named ``now`` / ``today`` / ``utcnow`` / ``time()`` /
``fromtimestamp`` — scoped to ``extract`` bodies, because a clock read in
paging, auth expiry, or request construction is not a bound decision.

A legitimate non-bound use inside ``extract`` belongs in ``ALLOWLIST`` with
a reason prefixed ``process:`` or ``policy:`` (the same reserved prefixes as
the spec-coverage exemptions table); an unreasoned or unlisted hit fails
the scan with the file, line, and the exact key to allowlist.
"""

from __future__ import annotations

import ast
from pathlib import Path

CONNECTORS = Path(__file__).resolve().parent.parent / "src" / "balt" / "connectors"

#: Attribute/name calls that read (or convert from) the wall clock.
WALL_CLOCK_CALLS = frozenset({"now", "today", "utcnow", "time", "fromtimestamp"})

#: Reserved reason prefixes, mirroring the spec-coverage EXEMPT table.
REASON_PREFIXES = ("process:", "policy:")

#: Allowlist: "<connector>/<file>.py:<attr>" -> reason. Empty today: no
#: connector reads the clock inside extract().
ALLOWLIST: dict[str, str] = {}


def _violations() -> list[str]:
    hits: list[str] = []
    for path in sorted(CONNECTORS.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            if node.name != "extract":
                continue
            rel = path.relative_to(CONNECTORS)
            for sub in ast.walk(node):
                if not isinstance(sub, ast.Call):
                    continue
                if isinstance(sub.func, ast.Attribute):
                    attr = sub.func.attr
                elif isinstance(sub.func, ast.Name):
                    attr = sub.func.id
                else:
                    continue
                if attr not in WALL_CLOCK_CALLS:
                    continue
                key = f"{rel}:{attr}"
                if key in ALLOWLIST:
                    reason = ALLOWLIST[key]
                    if not reason.startswith(REASON_PREFIXES):
                        hits.append(
                            f"{path}:{sub.lineno}: allowlist key {key!r} has reason "
                            f"{reason!r} without a reserved prefix "
                            f"{REASON_PREFIXES}"
                        )
                    continue
                hits.append(
                    f"{path}:{sub.lineno}: extract() calls {attr}() — SPEC 3.3 "
                    f"forbids wall-clock reads in extract(); if this is not a "
                    f"bound decision, add ALLOWLIST[{key!r}] with a "
                    f"'process:' or 'policy:' reason"
                )
    return hits


def test_spec_3_3_extract_bodies_never_read_wall_clock() -> None:
    # SPEC 3.3: every extraction bound derives from the window argument —
    # reading datetime.now() & friends inside extract() is not permitted.
    hits = _violations()
    assert not hits, "SPEC 3.3 wall-clock reads inside extract():\n  " + "\n  ".join(
        hits
    )
