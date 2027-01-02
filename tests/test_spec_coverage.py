"""SPEC.md clause-coverage registry: every MUST clause bound or exempted.

The 1.0 freeze gate ("frozen SPEC, every MUST tested") in executable form:

- SPEC.md's numbered clauses are parsed into blocks; a block enters the gate
  when it contains ``MUST`` or ``SHALL``.
- Test sources are scanned for bindings — functions named
  ``test_spec_<section>_<clause>_…`` (e.g. ``test_spec_4_3_…`` binds 4.3).
- The gated set and the discovered bindings are compared in both directions
  against ``EXEMPT``: an unbound clause, a binding that points at a clause
  SPEC.md no longer has, a dead exemption, or an unreasoned exemption each
  fail with a message naming the offender and the required pattern.

The check functions are pure (spec text + test sources + exemption table),
so the self-tests below exercise every failure mode against temp fixtures;
``test_every_gated_spec_clause_is_bound`` runs the same code over the real
SPEC.md and the real test tree and is part of the default unit suite.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
SPEC_PATH = REPO_ROOT / "SPEC.md"
TESTS_DIR = Path(__file__).resolve().parent

#: Clause blocks: a numbered line (`2.8 When …`) through the next clause or heading.
CLAUSE_LINE = re.compile(r"^(\d+\.\d+)\s")
HEADING_LINE = re.compile(r"^#{1,6}\s")

#: A clause block is gated when it carries an RFC 2119 obligation.
OBLIGATION = re.compile(r"\b(MUST|SHALL)\b")

#: Bindings live in test names: `def test_spec_<section>_<clause>_<rest>`.
BINDING = re.compile(r"(?m)^[ \t]*def[ \t]+(test_spec_(\d+)_(\d+)_[A-Za-z0-9_]*)")

#: Reserved exemption-reason prefixes (review polices what follows them).
REASON_PREFIXES = ("process:", "policy:")

#: Exemptions: clause id -> reason. Only clauses a unit test cannot establish
#: belong here; behavioral clauses MUST bind a test instead.
EXEMPT: dict[str, str] = {
    "7.1": "process: changelog callouts are release-time review, not unit-testable",
}


def parse_clauses(spec_text: str) -> dict[str, str]:
    """`{"2.8": <block text>}` for every numbered clause in SPEC.md."""
    clauses: dict[str, str] = {}
    current: str | None = None
    for line in spec_text.splitlines():
        if HEADING_LINE.match(line):
            current = None
            continue
        match = CLAUSE_LINE.match(line)
        if match:
            current = match.group(1)
            clauses[current] = line
        elif current is not None:
            clauses[current] += "\n" + line
    return clauses


def gated_clauses(spec_text: str) -> set[str]:
    """Clause ids whose block contains a MUST/SHALL obligation."""
    return {
        clause_id
        for clause_id, block in parse_clauses(spec_text).items()
        if OBLIGATION.search(block)
    }


def find_bindings(test_sources: Mapping[str, str]) -> dict[str, list[str]]:
    """`{"4.3": ["test_bitly.py: def test_spec_4_3_…"]}` for every binding found."""
    bindings: dict[str, list[str]] = {}
    for name, source in sorted(test_sources.items()):
        for match in BINDING.finditer(source):
            clause_id = f"{match.group(2)}.{match.group(3)}"
            line = source.count("\n", 0, match.start()) + 1
            bindings.setdefault(clause_id, []).append(
                f"{name}:{line}: {match.group(1)}"
            )
    return bindings


def check_coverage(
    spec_text: str,
    test_sources: Mapping[str, str],
    exempt: Mapping[str, str],
) -> list[str]:
    """Coverage violations; empty means the registry is green.

    Fails (in check order): exemption entries without a reserved reason
    prefix, dead exemptions (clause absent from SPEC.md), stale bindings
    (test names pointing at a clause SPEC.md no longer has), and gated
    clauses with neither a binding nor an exemption.
    """
    errors: list[str] = []
    clauses = parse_clauses(spec_text)
    gated = gated_clauses(spec_text)
    bindings = find_bindings(test_sources)

    for clause_id, reason in sorted(exempt.items()):
        if clause_id not in clauses:
            errors.append(
                f"dead exemption: clause {clause_id} is not in SPEC.md — "
                f"remove the entry ({reason!r})"
            )
            continue
        if not reason.startswith(REASON_PREFIXES):
            errors.append(
                f"exemption for clause {clause_id} has reason {reason!r} "
                f"without a reserved prefix {REASON_PREFIXES}"
            )

    for clause_id in sorted(bindings):
        if clause_id not in clauses:
            for where in bindings[clause_id]:
                errors.append(
                    f"stale binding: {where} references clause {clause_id}, "
                    "which no longer exists in SPEC.md — rename or delete "
                    "the test"
                )

    for clause_id in sorted(gated):
        if clause_id in bindings or clause_id in exempt:
            continue
        errors.append(
            f"unbound clause {clause_id}: SPEC.md requires a MUST/SHALL test "
            f"named test_spec_{clause_id.replace('.', '_')}_… or an EXEMPT "
            "entry with a 'process:'/'policy:' reason"
        )
    return errors


def _real_sources() -> dict[str, str]:
    """Every test source in the real tree, keyed by repo-relative path."""
    return {
        str(path.relative_to(REPO_ROOT)): path.read_text(encoding="utf-8")
        for path in sorted(TESTS_DIR.rglob("*.py"))
        if "__pycache__" not in path.parts
    }


# --- the gate (default unit suite) ------------------------------------------


def test_every_gated_spec_clause_is_bound() -> None:
    errors = check_coverage(
        SPEC_PATH.read_text(encoding="utf-8"), _real_sources(), EXEMPT
    )
    assert not errors, "SPEC coverage registry:\n  " + "\n  ".join(errors)


# --- registry self-tests (temp fixtures, every failure scenario) ------------


_SIMPLE_SPEC = """# BALT test spec

## 1. Data plane

1.1 Every stream MUST map onto Arrow IPC.
1.2 A stream has a schema.

## 2. Control

2.1 A connector MUST declare streams.
2.2 A stream MAY be partitioned.
"""


def _sources(*defs: str) -> dict[str, str]:
    return {"fixture.py": "\n\ndef placeholder() -> None:\n    pass\n" + "".join(defs)}


def test_all_bound_passes() -> None:
    sources = _sources(
        "def test_spec_1_1_streams_map_onto_arrow_ipc() -> None:\n    pass\n",
        "def test_spec_2_1_connector_declares_streams() -> None:\n    pass\n",
    )
    assert check_coverage(_SIMPLE_SPEC, sources, {}) == []


def test_unbound_clause_fails_naming_clause() -> None:
    sources = _sources(
        "def test_spec_1_1_streams_map_onto_arrow_ipc() -> None:\n    pass\n",
    )
    errors = check_coverage(_SIMPLE_SPEC, sources, {})
    assert len(errors) == 1  # 2.1 gated (MUST), 1.2/2.2 not gated (no MUST)
    assert "unbound clause 2.1" in errors[0]
    assert "test_spec_2_1_" in errors[0]


def test_deleted_binding_fails_the_suite() -> None:
    bound = _sources(
        "def test_spec_2_1_connector_declares_streams() -> None:\n    pass\n",
        "def test_spec_1_1_streams_map_onto_arrow_ipc() -> None:\n    pass\n",
    )
    assert check_coverage(_SIMPLE_SPEC, bound, {}) == []
    # the only test carrying 2.1's identifier disappears → 2.1 unbound
    del bound["fixture.py"]
    sources = _sources(
        "def test_spec_1_1_streams_map_onto_arrow_ipc() -> None:\n    pass\n",
    )
    assert any("unbound clause 2.1" in e for e in check_coverage(_SIMPLE_SPEC, sources, {}))


def test_stale_test_identifier_fails() -> None:
    sources = _sources(
        "def test_spec_1_1_streams_map_onto_arrow_ipc() -> None:\n    pass\n",
        "def test_spec_2_1_connector_declares_streams() -> None:\n    pass\n",
        "def test_spec_9_9_gone_from_the_spec() -> None:\n    pass\n",
    )
    errors = check_coverage(_SIMPLE_SPEC, sources, {})
    assert len(errors) == 1
    assert "stale binding" in errors[0]
    assert "9.9" in errors[0]


def test_dead_exemption_fails() -> None:
    sources = _sources(
        "def test_spec_1_1_streams_map_onto_arrow_ipc() -> None:\n    pass\n",
        "def test_spec_2_1_connector_declares_streams() -> None:\n    pass\n",
    )
    errors = check_coverage(_SIMPLE_SPEC, sources, {"8.4": "process: gone"})
    assert len(errors) == 1
    assert "dead exemption" in errors[0]
    assert "8.4" in errors[0]


def test_non_reserved_reason_prefix_fails() -> None:
    sources = _sources(
        "def test_spec_1_1_streams_map_onto_arrow_ipc() -> None:\n    pass\n",
        "def test_spec_2_1_connector_declares_streams() -> None:\n    pass\n",
    )
    # 1.2 exists in the fixture (so not dead) but its reason lacks a prefix
    errors = check_coverage(_SIMPLE_SPEC, sources, {"1.2": "cannot be tested"})
    assert len(errors) == 1
    assert "reserved prefix" in errors[0]


def test_exemption_satisfies_a_gated_clause() -> None:
    sources = _sources(
        "def test_spec_1_1_streams_map_onto_arrow_ipc() -> None:\n    pass\n",
    )
    assert check_coverage(_SIMPLE_SPEC, sources, {"2.1": "process: review-time"}) == []
