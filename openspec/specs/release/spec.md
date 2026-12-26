# release Specification

## Purpose

Guarantees that every published balt release is exactly the version that was
tagged, has passed the project's checks, installs as built, and reaches PyPI
without long-lived credentials stored in the repository.

## Requirements

### Requirement: Release versions match their tags

A release MUST refuse to publish when the pushed version tag `vX.Y.Z` differs
from `project.version` in `pyproject.toml`, and MUST proceed only when the
two are identical.

#### Scenario: Matching tag proceeds to publication

- **WHEN** tag `v0.3.0` is pushed and `pyproject.toml` declares version `0.3.0`
- **THEN** the release proceeds to build and publish

#### Scenario: Mismatch fails before anything is built or published

- **WHEN** tag `v0.4.0` is pushed and `pyproject.toml` declares version `0.3.0`
- **THEN** the workflow fails before building or publishing any artifact

### Requirement: Checks gate every release

The project's check gate (lint, type check, unit tests) MUST run against the
tagged commit, and any failure MUST prevent publication.

#### Scenario: Failing checks block publication

- **WHEN** the tagged commit fails any check-gate step
- **THEN** no artifact is published and the workflow reports failure

### Requirement: Published artifacts are installable

A release MUST build both an sdist and a wheel, and MUST verify in a clean
environment that the wheel installs and reports the released version on
import before anything is published.

#### Scenario: Clean install reports the released version

- **WHEN** the built wheel is installed into a fresh environment
- **THEN** `import balt` succeeds and the installed package version equals the
  tag's version

#### Scenario: Broken artifact blocks publication

- **WHEN** the wheel fails to install or import in the clean environment
- **THEN** no artifact is published

### Requirement: Publishing stores no long-lived credentials

Publication MUST authenticate to PyPI through trusted publishing (an OIDC
token exchange) and MUST NOT rely on API tokens or passwords stored in
repository secrets.

#### Scenario: OIDC exchange without stored secrets

- **WHEN** the publish job runs
- **THEN** it authenticates to PyPI via OIDC and no PyPI API token or
  password is configured in the repository
