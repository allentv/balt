# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation): `name`,
`streams()`, and `extract(stream, window) -> ExtractResult`, with
half-open tz-aware UTC `ExtractWindow` bounds and fixed `StreamSpec`
schemas. The `valkey` exemplar establishes caller-declared bindings for
arbitrary-source connectors (stream tuple on the constructor, no
`schemas.py`, pre-validation so schema drift raises with zero batches); the
same shape fits a server whose contents are arbitrary datasets. Format
parsing uses core `pyarrow` only — the same stack the google_play_console
connector uses for its pyarrow JSON parsing.

Driver facts verified against official sources:

- **`paramiko` 5.1.0** is the current PyPI release of the standard pure-Python
  SSH2 library ("SSH2 protocol library", Python >=3.9, ~24M weekly
  downloads; https://pypi.org/project/paramiko).
- `paramiko.SSHClient` provides `connect(hostname=..., port=..., username=...,
  password=..., key_filename=..., timeout=..., look_for_keys=..., allow_agent=...)`,
  `load_system_host_keys()`, `load_host_keys(filename)`,
  `set_missing_host_key_policy(...)` with the `RejectPolicy`/`AutoAddPolicy`
  classes, and `open_sftp()`
  (https://docs.paramiko.org/en/stable/api/client.html).
- `paramiko.SFTPClient` provides `listdir_attr(path='.')` returning
  `SFTPAttributes` (arbitrary order; documented fields `st_mode`, `st_size`,
  `st_uid`, `st_gid`, `st_atime`, `st_mtime`, plus `filename`), `open()`,
  `stat()`, and `close()`; instances are context managers
  (https://docs.paramiko.org/en/stable/api/sftp.html).
- The alternative **`asyncssh` 2.25.0** (18 Dec 2026, Python >=3.10,
  https://pypi.org/project/asyncssh/) is the maintained async SSH/SFTP
  client.

## Goals / Non-Goals

**Goals:**

- An `SftpConnector` with `name = "sftp"` and caller-declared
  `SftpStream(spec, directory, pattern, format)` bindings: mtime-windowed
  file selection, parquet/jsonl/csv dispatch, projection onto
  `StreamSpec.schema`, deterministic output, and the zero-batch
  validation guarantee.
- Configurable, verifiable connections: `BALT_SFTP_*` environment settings,
  password/key/agent authentication, and reject-on-unknown host keys.
- Tests green with the SSH/SFTP stack entirely faked (no live server).

**Non-Goals:**

- No writes, renames, deletes, directory creation, or shell/exec channels —
  the SFTP surface used is `listdir_attr` + `open(..., "rb")` + `close`.
- No schema introspection or auto-discovery — streams stay caller-declared
  (no `schemas.py`), no CSV dialect/encoding options in this revision
  (headered, comma-delimited UTF-8 is the supported dialect).
- No shared base class or helper module with any other connector — the
  protocol is structural; see Decisions 8.
- No recursive directory walks, symlinks-following, or globbing beyond a
  single-directory basename pattern; no resumable/partial transfers.

## Decisions

1. **Client: `paramiko`, behind the `sftp` extra (ADR 0003).** Paramiko is
   the de-facto standard synchronous SSH/SFTP library and the only one of
   the candidates whose model matches the protocol: `extract()` returns a
   synchronous `Iterator[pa.RecordBatch]`, whereas `asyncssh` would force an
   asyncio event loop (or a thread/loop bridge) inside every extraction for
   no throughput win — files must be read sequentially anyway to keep the
   deterministic order in Decision 5. The standard library has FTP (`ftplib`)
   but no SFTP. Paramiko is **LGPL-2.1**; like `psycopg` (LGPL) before it, it
   ships only as an optional extra — a separately distributed dependency
   whose license does not attach to balt's Apache-2.0 code — never as a core
   dependency. `paramiko` 5.1.0 (PyPI, verified) is the proposed floor:
   `sftp = ["paramiko>=5.1.0"]` in `[project.optional-dependencies]`, added
   to `all` and `dev` (dev ships every driver today).
2. **Package layout follows the arbitrary-source pattern.** New
   `src/balt/connectors/sftp/` with `__init__.py` re-exporting only
   `SftpConnector` and `SftpStream`, `connector.py`, `README.md`,
   `CHANGELOG.md`. No `schemas.py`: unlike the fixed house schemas of
   postgres/buildkite, datasets dropped on an SFTP server have arbitrary,
   deployment-specific contents — the schema arrives with the caller's
   `StreamSpec` binding (neo4j/valkey pattern), which also makes
   schema-drift handling uniform with those connectors.
3. **Window = file `st_mtime`, half-open UTC.** Each file's selection bound
   is `datetime.fromtimestamp(attr.st_mtime, tz=UTC)` tested as
   `start <= mtime < end`; bounds come only from `ExtractWindow`, never
   wall-clock. Chosen over a declared time column inside records because
   (a) mtime is always present on a listing (`SFTPAttributes.st_mtime`,
   verified) while arbitrary parquet/JSONL/CSV datasets may carry no time
   column at all, (b) file-level selection is the SFTP analogue of partition
   pruning — the file is the partition, its mtime the partition key — so
   out-of-window files are never downloaded, and (c) it keeps filtering off
   the record path entirely: selected files are emitted whole. Trade-off: a
   file whose mtime lands in the window contributes all its records even if
   some records' logical times fall outside; that is documented behavior and
   reruns converge via `overwrite_partition`. Entries without `st_mtime`
   raise naming the path (a listing that cannot be windowed must not
   silently drop data).
4. **Format dispatch, core pyarrow only.** Per stream `format`:
   - `parquet` — `pyarrow.parquet` over an in-memory buffer: read the file
     schema, validate declared columns, `select` + `cast` to
     `spec.schema`;
   - `csv` — `pyarrow.csv.read_csv` on the bytes (headered, comma, UTF-8),
     then the same select/cast;
   - `jsonl` — line-by-line `json.loads` (each line must be a JSON object),
     declared-column presence checked on every record, then
     `pa.Table.from_pylist(records, schema=spec.schema)`.
   Everything is core `pyarrow`; no extra beyond `paramiko`. Explicit null
   values in a present column are valid nulls; a *missing* declared column
   (parquet schema, CSV header, or any JSONL record) raises naming
   stream + column. `cast` failures raise naming stream + column too.
5. **Two-phase extract: validate, then emit.** `extract()` (a generator)
   runs phase 1 before its first yield: `listdir_attr(directory)` → keep
   regular files (`stat.S_ISDIR` on `st_mode` when present) whose basename
   `fnmatch`es the stream pattern → mtime window filter → **sort by full
   path** → read each file (`open(path, "rb").read()`) → parse + validate +
   project. Any config, parse, transfer, or column error therefore surfaces
   with zero batches emitted. Phase 2 concatenates the projected tables in
   file order and yields `pa.RecordBatch` slices of `_BATCH_ROWS = 10_000`
   rows with `spec.schema`, exactly as valkey does. An unknown stream name
   raises listing the declared streams.
6. **Config: `SftpSettings` (`pydantic-settings`) + constructor overrides.**
   Fields map 1:1 to `BALT_SFTP_HOST` (required), `BALT_SFTP_PORT`
   (default 22), `BALT_SFTP_USERNAME` (required), `BALT_SFTP_PASSWORD`,
   `BALT_SFTP_PRIVATE_KEY` (local path to a key file),
   `BALT_SFTP_PRIVATE_KEY_PASSPHRASE`, `BALT_SFTP_KNOWN_HOSTS` (known_hosts
   file, defaulting to `~/.ssh/known_hosts` when present). Constructor
   keyword arguments win over environment values (valkey precedence rule).
   Missing host/username raise `ValueError` naming `BALT_SFTP_HOST` /
   `BALT_SFTP_USERNAME`; an unreadable key path names
   `BALT_SFTP_PRIVATE_KEY`; a configured-but-missing known-hosts file names
   `BALT_SFTP_KNOWN_HOSTS`. Credentials exist only in settings — never in
   code or fixtures.
7. **Verified host keys; read-only surface.** Per connect: build one
   `SSHClient`, `load_system_host_keys()`, `load_host_keys(...)` for the
   resolved known-hosts file when one exists, and
   `set_missing_host_key_policy(RejectPolicy())` — never `AutoAddPolicy`,
   so an unknown or changed host key refuses the connection. Auth uses
   `password=`, `key_filename=` (+ `passphrase=`), and/or the agent
   (`look_for_keys`/`allow_agent` defaults). The client and its SFTP
   session are closed in `finally` on every path. Failures while
   connecting/host-verifying raise `ConnectionError("sftp connection
   failed: ...")` chained to the original, with host-key rejections also
   naming `BALT_SFTP_KNOWN_HOSTS`; transfer failures raise
   `ConnectionError("sftp read failed: ...")` chained; malformed file
   content raises `ValueError("sftp file <path>: ...")` chained. A missing
   extra raises `ImportError` naming `pip install "balt-etl[sftp]"`.
8. **Independent duplicate vs. the Azure Blob and GCS file-source changes,
   by house precedent.** Those sibling changes solve the same
   file-set-extraction problem for object stores. The house precedent
   (`postgres`/`redshift`, `valkey`/`redis`) is near-duplicate independent
   connectors: duplication is preferred over coupling. This connector
   therefore has **no shared base class, no shared helpers, and no
   cross-imports between connector packages** — `balt.connectors.sftp`
   imports nothing from any other connector package and vice versa; it
   stands alone behind the structural protocol.
9. **Tests fake the whole SSH stack at one seam.** The connector creates
   its connection through a module-level factory that tests monkeypatch
   with a fake exposing `listdir_attr/open/close` (an `SFTPAttributes`-shaped
   record with `filename`/`st_mtime`/`st_mode`; `open` returning
   `io.BytesIO`). `tests/test_sftp_connector.py` builds parquet, JSONL, and
   CSV bytes in-memory with pyarrow/stdlib and covers the five mandated
   cases plus mtime boundary selection, listing-order independence, format
   dispatch, config precedence, missing-extra wording, host-key refusal,
   and batching at `_BATCH_ROWS=2`. The contract gate registers an
   `_sftp_contract_case` factory using the same fake — no live server, no
   network.

## Risks / Trade-offs

- **Full-window materialization in memory**: required for the zero-batch
  cross-file validation guarantee and uniform 10,000-row slicing, same
  trade-off as the valkey connector's validate pass. Bounded by the
  orchestrator's window slicing; a future streaming-with-schema-prevalidation
  mode for parquet/csv (schemas known before data) is a compatible
  optimization.
- **mtime granularity and semantics are server-side**: SFTP mtimes are
  whole seconds and reflect upload/touch time, not record time; producers
  that rewrite files in place inside a window make prior windows non-replay
  stable. Documented: selection keys on mtime, reruns reconcile via
  `overwrite_partition`.
- **LGPL dependency**: paramiko is LGPL-2.1 but only an optional extra
  (precedent: psycopg extras), so balt's Apache-2.0 core stays unaffected.
- **No live integration test**: same seam as every other connector — the
  contract gate plus the mocked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory, adds the `sftp` extra to `pyproject.toml`, and
archives the change.
