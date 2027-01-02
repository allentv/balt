# Security Policy

## Supported versions

Pre-1.0: only the latest release line receives security fixes.

| Version | Supported |
| --- | --- |
| 0.4.x | ✅ |
| < 0.4.x | ❌ |

Upgrade to the newest release; older lines are not backported.

## Dependency advisories

Dependabot alerts without an upstream fix are dismissed with a
`tolerable_risk` justification and re-checked on a **quarterly cadence**
(next review: 2027-04-02). As of 2027-01-02, eight alerts affecting the
optional `chromadb` extra and its `orjson` transitive dependency had **no
published fixed version** — the latest upstream releases were still inside
the vulnerable ranges. The extra is optional and resolves empty on
Python ≥3.15; when upstream ships a fix, the pin moves and the dismissals
are removed rather than left standing.

## Reporting a vulnerability

Report privately through
[GitHub Security Advisories](https://github.com/allentv/balt/security/advisories/new).
Do **not** open a public issue for a suspected vulnerability.

Include, when possible:

- the affected version (`balt-etl` release or commit),
- a minimal reproduction or proof of concept,
- the impact (what an attacker gains, which credentials or data are exposed).

What to expect:

- acknowledgement within 7 working days,
- triage and a fix or mitigation plan discussed with you before any public
  disclosure,
- coordinated disclosure targeting 90 days from the initial report,
  sooner by mutual agreement,
- credit in the advisory unless you request otherwise.

## Scope

In scope, in the `allentv/balt` repository:

- the `balt-etl` package itself — contract layer (`src/balt/contracts.py`),
  CLI (`src/balt/_cli.py`), all connectors and writers;
- the release pipeline: tags are verified against `pyproject.toml` and
  published to PyPI through trusted publishing (OIDC), so there are no
  long-lived PyPI credentials to steal from this repository.

Notes for reporters:

- **Credentials**: connectors read credentials from environment variables or
  constructor arguments. A report must never include a real secret; use
  redacted fixtures.
- **Third-party dependencies**: vulnerabilities in a dependency are in scope
  for the version of that dependency this repo pins — report them here and
  we will coordinate with the upstream project.
- **Protocol questions**: behavior mandated by `SPEC.md` (BALT 0.4) is not a
  vulnerability by itself; file those as regular issues.
