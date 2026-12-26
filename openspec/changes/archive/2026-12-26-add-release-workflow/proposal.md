# Proposal

## Why

balt is positioned as a pip-installable library — the `dlt`-core model — that
orchestrators like Airflow import from their own environment, but there is no
way to actually get a release into that environment: no publish automation,
no PyPI presence, and no documented release process. Everything else is ready
(hatchling build backend, uv toolchain, the SPEC 7.1 versioning rules, CI
checks); the distribution channel is the missing link.

## What Changes

- New `.github/workflows/release.yml`: a `v*`-tag-triggered pipeline that
  runs the full check gate, enforces that the tag matches `pyproject.toml`'s
  version, builds sdist + wheel, smoke-installs the wheel into a clean
  environment, and only then publishes to PyPI via trusted publishing (OIDC —
  no stored API tokens).
- `balt.__version__` sourced from package metadata, so library consumers can
  check what they imported (single source of truth stays `pyproject.toml`).
- Distribution rename `balt` → `balt-etl`: PyPI's new-project name-similarity
  screen rejects `balt` (one edit from the existing `balto`, two from
  `baltic`), so the project publishes as `balt-etl` while the import package
  stays `balt`. The sweep covers `pyproject.toml` (name and the
  self-referential `all` extra), the `__version__` metadata lookup, the
  workflow's smoke assertion, the connector's missing-extra message and its
  test matcher, the extras strings in README/ARCHITECTURE/writer docstrings,
  and SPEC §7.2.
- README "Releasing" section documenting the human steps (version bump, tag,
  one-time PyPI trusted-publisher registration) and making the `pip install`
  line verifiable against a real distribution.
- No library behavior change, no new runtime dependencies, no changes to
  `contracts.py`, `testing.py`, writers, or connectors.

## Capabilities

### New Capabilities

- `release`: guarantees for publishing balt to PyPI — tag/version
  consistency, check-gated publication, installability of the built artifacts,
  and credential-free publishing.

### Modified Capabilities

(none — `openspec/specs/` currently holds `connectors/postgres` and
`stream-schema-projection`, neither touched here)

## Impact

- **SPEC.md: affected (§7.2 only).** The release process itself changes no
  protocol obligation — it *consumes* the SPEC 7.1 versioning rules (tags are
  `vX.Y.Z` forms of `project.version`) — but the distribution rename
  rewrites the extras examples in §7.2 (`balt[iceberg]` → `balt-etl[iceberg]`,
  likewise `delta` and `all`). This change's tasks include that SPEC.md edit;
  nothing in §1–§4 changes meaning.
- **pyproject.toml version: not bumped by this change.** During 0.x the
  version moves only with contract changes (SPEC 7.1); this change adds
  machinery at the current 0.2.0, and the workflow itself refuses any tag
  that does not match the file — future releases bump it as their first step.
  The rename does not move it either: nothing was ever published under
  `balt`, so the first release is `balt-etl==0.2.0`.
- **Code**: one new workflow file; `src/balt/__init__.py` gains `__version__`;
  a README section. CI (`ci.yml`) is untouched.
- **Dependencies**: none added — build tooling (uv, hatchling) already
  present; publishing authenticates through GitHub's OIDC, so no PyPI token
  secret exists to store or rotate.
- **External prerequisites**: the `balt-etl` project must be claimed on PyPI
  and a trusted publisher registered for `release.yml` (environment `pypi`) —
  one-time manual steps, documented in the README section this change adds.
  The name `balt` itself is blocked by the similarity screen unless later
  appealed.
