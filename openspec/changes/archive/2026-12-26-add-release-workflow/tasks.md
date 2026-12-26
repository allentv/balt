# Tasks

## 1. Release workflow

- [x] 1.1 Create `.github/workflows/release.yml` with the `v*` tag trigger and
  a `verify` → `release` job chain (`release` `needs:` verify; version guard,
  build, smoke, and publish steps in that order inside `release`;
  `id-token: write` and `environment: pypi` on `release` only); verify with a
  YAML parse plus static assertions that `release` needs `verify`, exactly one
  job carries `id-token: write`, and no `password`/`user`/token secret
  reference appears anywhere in the file
  (`uv run --with pyyaml python <assertion snippet>`).
- [x] 1.2 Implement the version guard (`tomllib` comparison of the tag against
  `project.version`) and the clean-install smoke step inside the workflow;
  verify both guard outcomes by running the same snippets locally — matching
  versions exit 0, a mismatched tag exits non-zero with a message naming both
  values.

## 2. Library surface

- [x] 2.1 Add `__version__` to `src/balt/__init__.py`, sourced from
  `importlib.metadata.version("balt-etl")`; verify with
  `uv run python -c "import balt, importlib.metadata as m; assert balt.__version__ == m.version('balt-etl') == '0.2.0'"`,
  and `uv run ruff check src/balt && uv run pyrefly check src/balt` staying
  green.

## 3. Documentation

- [x] 3.1 Add a README "Releasing" section: bump `pyproject.toml` (plus the
  SPEC designation when the contract changed), tag `vX.Y.Z`, push; the
  one-time PyPI trusted-publisher registration naming `release.yml` and
  environment `pypi`; never move a tag after a successful publish; verify
  every claim matches the workflow file by grepping `release.yml` for the
  trigger pattern, environment name, and workflow filename and confirming
  they are identical to the README text.

## 4. Verification

- [x] 4.1 Reproduce the build-and-smoke path locally end to end: clean
  `dist/`, `uv build`, create a fresh venv, install `dist/*.whl`, then
  `import balt` and assert the installed version equals `project.version`;
  verify every command exits 0.
- [x] 4.2 Run the full gate `mise run check` (ruff, pyrefly, unit tests)
  after the `__version__` change; verify exit 0.

## 5. Distribution rename (balt-etl)

- [x] 5.1 Rename the distribution: `pyproject.toml` `name` and the
  self-referential `all` extra; regenerate `uv.lock`; verify
  `uv sync --all-extras` succeeds and
  `uv run python -c "import importlib.metadata as m; assert m.version('balt-etl') == '0.2.0'"`.
- [x] 5.2 Sweep every remaining distribution-name reference: `balt.__version__`
  metadata lookup, the connector's missing-extra message (module docstring and
  error text) and its unit-test matcher, writer docstrings, the workflow smoke
  assertion, README and ARCHITECTURE install lines, README's "claims the …
  project name"; verify a grep finds no remaining `balt[` distribution
  reference (warehouse names and module paths keep `balt`) and
  `pytest -q tests/test_postgres_connector.py` passes.
- [x] 5.3 Update SPEC.md §7.2 extras strings to `balt-etl[...]` and record the
  renamed error message in the `specs/connectors/postgres` delta; verify
  `openspec validate add-release-workflow --strict` passes and SPEC.md
  contains `balt-etl[iceberg]`.
- [x] 5.4 Re-run the release path end to end under the new name: `uv build` →
  fresh venv → install wheel → `import balt` with
  `m.version('balt-etl') == project.version`, then `mise run check`; verify
  both exit 0.

## Workflow follow-up

- One-time before the first tag: claim/register the trusted publisher on
  PyPI for this repository (workflow `release.yml`, environment `pypi`).
- Cut the first release by tagging `v0.2.0` once CI is green, and confirm the
  project page appears on PyPI.
- Archive the change after review (`openspec archive`) so
  `openspec/specs/release/` is created from the delta.
