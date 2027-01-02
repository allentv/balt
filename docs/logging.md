---
title: Logging
description: balt's logging contract — silent by default, the balt.* logger hierarchy, what lands at INFO vs DEBUG, and how to turn it on.
---

# Logging

balt emits standard-library `logging` records and nothing else — no
dependency, no JSON schema, no handler of its own. This page is the contract:
what is logged, at which level, and how to see it.

## Silent by default

Importing balt configures nothing. The package attaches a single
`logging.NullHandler` to its `balt` logger, which means:

- no handlers, formatters, or levels are added to your application's loggers;
- with no host configuration, balt's output is empty — no stderr noise, not
  even WARNING;
- your configuration for the `balt` hierarchy still receives every record
  unchanged (the `NullHandler` marks records handled but does not stop
  propagation to root).

Configuring log output is entirely the embedding application's decision.

## The `balt.*` logger hierarchy

Every record balt emits comes from a logger named under `balt.`, so you can
select balt's records — and only balt's — with one logger name:

| Logger name                    | Emits                                          |
| ------------------------------ | ---------------------------------------------- |
| `balt.writers.<name>`          | load lifecycle (target, mode, rows, duration)  |
| `balt.connectors.<name>`       | extract entry (stream + window bounds)         |
| `balt._cli`                    | vendor-CLI execution context (DEBUG)           |

Third-party records (`pyiceberg`, `deltalake`, `psycopg`, your orchestrator)
never pass through these loggers, so a handler on `balt` never accidentally
captures them.

## INFO vs DEBUG

- **INFO** — one record per completed load (target relation, write mode, row
  count, batch count, elapsed seconds), and one record on entry to every
  connector `extract()` (stream name plus the requested `window.start` /
  `window.end` bounds, even for a zero-row window). A host at INFO sees one
  record per load — never one per row or per batch.
- **DEBUG** — per-batch progress in the writers' streaming loops, and the
  vendor-CLI seam in `balt._cli` (binary name plus elapsed seconds).

Errors are exceptions, not log records: balt never logs an exception it
raises. Catch it where you handle it and log it at your boundary — that
avoids double-reporting.

**No record ever contains a password, token, API key, private key, or a
credential-bearing URI.** Records name hosts, databases, schemas, tables,
streams, windows, counts, and durations — the identifying details an operator
needs, never the material that grants access. This is enforced by a test, not
just review.

## Enabling logging

balt follows the standard library, so any host-side configuration works. The
minimal setup:

```python
import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
```

With that in place, a load prints one line when it completes:

```text
2026-01-02 10:15:04 INFO balt.writers.files: load completed relation=events/ mode=overwrite_partition rows=40 batches=3 seconds=0.412
```

To see per-batch and vendor-CLI detail too, drop balt to DEBUG:

```python
logging.getLogger("balt").setLevel(logging.DEBUG)
```

For structured logging, route `balt.*` through your formatter of choice —
balt emits `%`-style lazy messages precisely so any formatter can render them:

```python
logging.config.dictConfig({
    "version": 1,
    "formatters": {"json": {"()": "pythonjsonlogger.json.JsonFormatter"}},
    "handlers": {"stdout": {"class": "logging.StreamHandler", "formatter": "json"}},
    "loggers": {"balt": {"handlers": ["stdout"], "level": "INFO", "propagate": False}},
})
```

Per-logger tuning works as usual — e.g. keep writers at INFO while quieting a
noisy connector:

```python
logging.getLogger("balt.writers").setLevel(logging.INFO)
logging.getLogger("balt.connectors").setLevel(logging.WARNING)
```

---

See also: [SPEC.md](/SPEC) (the normative contract) ·
[Architecture](/ARCHITECTURE) (writers, testing) ·
[AGENTS.md](/AGENTS.md) (contributor rules)
