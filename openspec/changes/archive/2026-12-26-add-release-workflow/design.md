# Design

## Context

See proposal.md — Why. Relevant state:

- Build backend (hatchling, `src/` layout) and uv toolchain are already in
  place; `uv sync --all-extras` reproduces the dev environment anywhere.
- `ci.yml` runs lint + type check + unit tests on branch pushes; nothing runs
  on tags.
- SPEC 7.1 defines what a version means; `pyproject.toml` is the single
  version source (0.2.0 today).
- PyPI rejects `balt` at the new-project name-similarity screen — `balto` and
  `baltic` both exist (one and two edits away) — while `balt-etl` is
  unclaimed (404 on the project endpoint). See D8.

## Goals / Non-Goals

**Goals:**

- One-command releases: bump, tag `vX.Y.Z`, push — the pipeline does the rest.
- Impossible to publish a version that disagrees with its tag, an unverified
  commit, or an artifact that does not import.
- Zero long-lived credentials in the repository.

**Non-Goals:**

- TestPyPI rehearsal channel (add later if dry runs are ever needed).
- Changelog generation, GitHub Release notes, or documentation hosting.
- Container image publishing (consumers build their own Airflow images).
- Signing beyond what PyPI provenance provides natively.

## Decisions

### D1: Trigger on tag push, not Release events or manual dispatch

`on: push: tags: ["v*"]` is the smallest trigger that matches the repo's
existing version discipline: the tag name is already defined by SPEC 7.1 as
the `vX.Y.Z` form of `project.version`. Alternatives rejected: GitHub
Release *published* event (two places to keep in sync — tag and release),
`workflow_dispatch` (adds a version input that could disagree with the file;
the version guard would then always fail), schedule (nothing to publish on
a clock).

### D2: Trusted publishing (OIDC) instead of a PyPI API token

The publish job requests `permissions: id-token: write` and exchanges it for
a short-lived PyPI token; no repository secret exists to leak or rotate.
Prerequisite: a one-time trusted-publisher registration on PyPI naming the
repo, the workflow file, and the `pypi` environment. Failure mode before
registration is a failed job — it cannot publish, which is the safe
direction. Alternative rejected: `PYPI_API_TOKEN` secret (works, but is the
thing every leak review worries about and needs rotation policy).

### D3: Two jobs — verify, then one release job ending in publish

```text
verify (check gate)  →  release (version guard → uv build → clean-install smoke → publish)
```

`release` `needs:` `verify`, so every gate in the specs maps to a job edge or
to step order inside the release job. Keeping build, smoke, and publish in
ONE job means the exact wheel that passed the smoke test is the wheel that
gets published — no artifact-transfer step, and no third-party
artifact-action version to pin. The verify job re-runs the check gate on the
*tagged commit* rather than trusting branch CI — tags can be pushed to any
commit. The release job runs under `environment: pypi`, which keeps the door
open for required reviewers later without editing the workflow.

### D4: Version guard reads pyproject with `tomllib`, not regex

`uv run python -c "import tomllib; …"` compares `project.version` against
`GITHUB_REF_NAME` — no pattern that could mis-parse a multiline version or a
comment. The comparison and both outcomes (match proceeds, mismatch exits
non-zero with a message naming both values) are exercised locally as a task,
because the mismatch path is the one that must work on the day it matters.

### D5: Smoke-install the wheel instead of `twine check`

Metadata validation is implied by the stronger check: create a throwaway
venv, `uv pip install dist/*.whl`, then `import balt` and compare
`importlib.metadata.version("balt")` to the tag. This proves the artifact
installs with its dependencies and that the package is actually importable —
which `twine check` cannot. Alternative rejected: installing the sdist too
(the wheel is what pip users get; the sdist is validated by PyPI's own
processing at upload).

### D6: `balt.__version__` comes from package metadata

`src/balt/__init__.py` sets `__version__ = importlib.metadata.version("balt-etl")`
— one source of truth (`pyproject.toml`), no generated `_version.py` to keep
in sync, and the smoke test's import check exercises the same lookup consumers
would use. Requires the package to be installed (true in every environment
this repo and its users run in).

### D7: `uv build` for artifacts

The repo is uv-owned end to end (`mise.toml`, `uv.lock`); using a second
build frontend (`python -m build`) would introduce a parallel toolchain for
no gain. `uv build` invokes the same hatchling backend either way.

### D8: Distribution name `balt-etl`, import name stays `balt`

PyPI's anti-typosquatting screen rejected `balt` as too similar to existing
projects (`balto` is one edit away, `baltic` two). Distribution name and
import name are independent in Python, so the project publishes as
`balt-etl` — brand and protocol stay "BALT" everywhere — while
`import balt` and every documented module path remain unchanged.
Alternatives rejected: `balt-core` / `bounded-arrow` (viable, but
`balt-etl` keeps the brand and names the job), appealing the rejection
(manual, no self-serve path, not worth blocking the first release). Cost:
one mechanical sweep of every distribution-name reference, recorded as
group 5 tasks.

## Risks / Trade-offs

- [First release fails until PyPI setup is done] → both prerequisites
  (project claim is implicit in trusted-publisher registration for a new
  name; publisher registration) are one-time and documented in the README
  section this change adds; the workflow fails closed.
- [Tag moved or pushed to a non-release commit] → verify job re-runs the
  full gate on exactly that commit; a bad tag produces a failed job, and if
  it published, the fix is a new patch version — tags are never moved after
  a successful publish (stated in the README section).
- [Version-guard parsing drifts from pyproject layout] → `tomllib` reads the
  standard `project.version` key; if it is missing, the guard exits non-zero
  (fails closed), which the local task verifies.
- [`balt-etl` claimed by someone else later] → it is unclaimed today (404);
  a pending-publisher registration does not reserve the name, so register and
  tag promptly. `balt` itself stays blocked by the similarity screen unless
  appealed.

## Migration Plan

Purely additive: no existing workflow, module, or API changes. Rollback is
deleting `release.yml`. The first real release (tag `v0.2.0`) exercises the
whole path; until then the pipeline's gates are verified by the local task
reproductions.

## Open Questions

None. (PyPI name availability was checked and resolved: the name is
unclaimed.)
