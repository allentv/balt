# Sftp connector

Extracts fixed-schema, window-bounded record streams from parquet, JSONL,
and CSV datasets dropped on an SFTP server into Arrow record batches, so
balt pipelines can load partner exports, database dumps, and application
file drops into Iceberg, Delta, or flat files.

## Install

The SSH/SFTP client is an optional extra and is imported lazily on first
extract, so the rest of balt never loads it:

```bash
pip install "balt-etl[sftp]"
```

Using the connector without the extra raises an `ImportError` naming
`balt-etl[sftp]`.

## Configuration

Environment loading goes through `SftpSettings` (a `pydantic-settings`
`BaseSettings` class) whose field descriptions name each variable, so
`SftpSettings()` reads them directly. An explicit constructor argument
always wins over the environment, and a missing required value raises an
error naming the variable. Credentials are never hardcoded.

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_SFTP_HOST` | SSH server hostname | Yes, unless `host=` is passed | `host` |
| `BALT_SFTP_PORT` | SSH port (defaults to `22`) | No | `port` |
| `BALT_SFTP_USERNAME` | SSH username | Yes, unless `username=` is passed | `username` |
| `BALT_SFTP_PASSWORD` | Password for password authentication | No | `password` |
| `BALT_SFTP_PRIVATE_KEY` | Local path to a private key file | No | `private_key` |
| `BALT_SFTP_PRIVATE_KEY_PASSPHRASE` | Passphrase for the private key | No | `private_key_passphrase` |
| `BALT_SFTP_KNOWN_HOSTS` | Known-hosts file for host-key verification | No — defaults to `~/.ssh/known_hosts` when that file is present | `known_hosts` |

Authentication uses the password, the private key file (optionally
passphrase-protected), and/or the SSH agent — whichever the server
accepts. A `BALT_SFTP_PRIVATE_KEY` path that cannot be read, or a
configured `BALT_SFTP_KNOWN_HOSTS` file that is missing, raises a
`ValueError` naming the variable.

### Host-key verification

Server host keys are verified on every connect: system host keys plus the
resolved known-hosts file are loaded into the SSH client and a reject
policy installed, so an unknown or changed host key **refuses** the
connection (never auto-adds). The refusal names `BALT_SFTP_KNOWN_HOSTS` so
the operator knows where to record the server's key. Connect and
host-key failures raise a chained `ConnectionError` that preserves the
original failure.

## Streams

Streams are declared by the caller, never introspected: each
`SftpStream(spec, directory, pattern, format)` binds one fixed `StreamSpec`
to one remote directory. The connector lists only that directory, keeps
only regular files whose basename matches the pattern (directories and
non-matching files are skipped), and parses each survivor per `format`:

| `format`  | Parsing                                                              |
| --------- | -------------------------------------------------------------------- |
| `parquet` | `pyarrow.parquet` schema-then-data read                               |
| `jsonl`   | line-by-line `json.loads`, one JSON object per line                    |
| `csv`     | `pyarrow.csv.read_csv` — headered, comma-delimited, UTF-8             |

`format` must be one of `parquet`, `jsonl`, `csv`; anything else raises at
construction naming the stream. JSONL timestamp columns accept ISO-8601
strings (naive values read as UTC).

### mtime window semantics

Selection keys on each file's modification time, not on record contents: a
file is read when its `st_mtime` (normalized to tz-aware UTC) falls in the
half-open window `[start, end)` derived **solely** from the
`ExtractWindow` argument — never the wall clock. The file is the partition
and its mtime the partition key, so out-of-window files are never
downloaded; a file whose mtime lands in the window contributes all of its
records even if some record times fall outside (reruns reconcile via
`overwrite_partition`). A listed entry that should be read but has no
modification time raises naming its path. Selected files are sorted
lexicographically by full path, so an unchanged server yields identical
batches on every rerun.

### Projection and schema drift

Every file is parsed, validated, and projected before any batch is
emitted: exactly the declared columns are emitted (source columns not
declared are dropped), values are cast to `StreamSpec.schema`, and
explicit nulls in a present column are emitted as nulls. A declared column
missing from any in-window file — a parquet schema, a CSV header, or any
JSONL record — raises naming the stream and the column with **zero batches
emitted**; malformed file content raises a `ValueError` naming the path.
Batches carry 10,000 rows in file order.

### Read-only guarantee

The SFTP surface used is strictly `listdir_attr` + `open(path, "rb")` +
`close`: the connector never writes, renames, deletes, or moves remote
files, creates directories, or opens exec channels.

## Usage

```python
from datetime import UTC, datetime

import pyarrow as pa

from balt import ExtractWindow
from balt.connectors.sftp import SftpConnector, SftpStream
from balt.contracts import StreamSpec

spec = StreamSpec(
    name="events",
    schema=pa.schema(
        [
            pa.field("id", pa.string()),
            pa.field("event_date", pa.string()),
            pa.field("event_ts", pa.timestamp("us", tz="UTC")),
        ]
    ),
    partition_by=("event_date",),
)

connector = SftpConnector(
    streams=(
        SftpStream(
            spec=spec,
            directory="/drops/partner",
            pattern="*.parquet",
            format="parquet",
        ),
    ),
    # host="sftp.partner.example", username="balt",  # or BALT_SFTP_* env vars
)
batches = connector.extract(
    "events",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 1, 2, tzinfo=UTC),
        partition_column="event_date",
    ),
)
```

## Layout

- `__init__.py` — public re-exports only (`SftpConnector`, `SftpStream`);
  there is no `schemas.py` because datasets on an SFTP server are
  arbitrary — the schema arrives with the caller's `StreamSpec` binding
- `connector.py` — implementation (settings resolution, host-key-verified
  connection, mtime window selection, format dispatch, projection,
  batching, error translation)
- `CHANGELOG.md` — revision history for this connector

The behavior contract lives in `openspec/specs/connectors/sftp/spec.md`;
unit tests live in `tests/test_sftp_connector.py`.
