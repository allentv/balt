# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/sftp/` with `__init__.py`
      re-exporting `SftpConnector`, `SftpStream`, plus
      `README.md`/`CHANGELOG.md` matching the valkey connector layout (no
      `schemas.py` — datasets are caller-declared bindings per design.md
      Decision 2) — verify the package imports (`python -c "from
      balt.connectors.sftp import SftpConnector, SftpStream"`).
- [ ] 1.2 Declare `SftpStream(spec, directory, pattern, format)` validating
      `format` against `{"parquet", "jsonl", "csv"}` and the constructor
      `SftpConnector(*, streams: tuple[SftpStream, ...], ...)` with
      duplicate/unknown stream-name rejection — verify with tests: a bad
      format is rejected at construction naming the stream, unknown extract
      stream names raise listing the declared streams.

## 2. Configuration and connection

- [ ] 2.1 Implement `SftpSettings` (`pydantic-settings`, env prefix
      `BALT_SFTP_`): `host`, `port` (default 22), `username`, `password`,
      `private_key`, `private_key_passphrase`, `known_hosts` (default
      `~/.ssh/known_hosts` when present), with constructor keyword
      overrides winning over environment — verify with tests: env-only
      resolution, constructor overrides env, defaults applied, missing host
      names `BALT_SFTP_HOST`, missing username names `BALT_SFTP_USERNAME`,
      unreadable key path names `BALT_SFTP_PRIVATE_KEY`, configured
      known-hosts file missing names `BALT_SFTP_KNOWN_HOSTS`.
- [ ] 2.2 Implement the connection seam per design.md Decisions 1 and 7:
      lazy `paramiko` import raising `ImportError` naming
      `pip install "balt-etl[sftp]"`, one `SSHClient` per extract with
      `load_system_host_keys()` + `load_host_keys(...)` +
      `RejectPolicy()` (never `AutoAddPolicy`), password/key/agent
      authentication, `open_sftp()`, both closed in `finally` on every
      path, connect/host-key failures translated to chained
      `ConnectionError("sftp connection failed: ...")` with host-key
      rejections naming `BALT_SFTP_KNOWN_HOSTS` — verify with tests:
      missing extra wording, unreachable host preserves the original
      failure, unknown host key refuses and names `BALT_SFTP_KNOWN_HOSTS`.
- [ ] 2.3 Keep the connector strictly read-only: only `listdir_attr`,
      `open(path, "rb")`, and `close()` are called on the SFTP session; no
      writes, renames, deletes, or exec channels — verify with a fake that
      records calls and fails on any method outside that surface.

## 3. Extraction pipeline

- [ ] 3.1 Implement listing, filtering, and ordering per design.md Decision
      5: `listdir_attr(directory)` per stream, skip directories
      (`stat.S_ISDIR` on `st_mode`), `fnmatch` basename against the
      pattern, mtime window test `start <= datetime.fromtimestamp(st_mtime,
      tz=UTC) < end` with bounds only from `ExtractWindow` (no wall-clock),
      entry missing `st_mtime` raises naming the path, survivors sorted
      lexicographically by full path — verify with tests: half-open
      boundary files kept/dropped, historical window independent of now,
      listing order never changes output, non-matching files and
      directories skipped, missing mtime raises.
- [ ] 3.2 Implement format dispatch with core pyarrow only: parquet via
      `pyarrow.parquet` schema-then-data read, csv via
      `pyarrow.csv.read_csv` (headered, comma, UTF-8), jsonl via
      line-by-line `json.loads` requiring JSON objects — verify with tests:
      one populated file of each format yields `spec.schema` batches.
- [ ] 3.3 Implement projection/validation per design.md Decisions 4–5:
      select declared columns only, `cast` to `spec.schema`, declared
      column absent from a parquet schema / CSV header / any JSONL record
      raises naming stream + column with zero batches, explicit nulls
      preserved, malformed file content raises `ValueError` naming the path,
      then emit 10,000-row batches in file order (`_BATCH_ROWS=2` in tests)
      — verify with tests: added source columns leave the stream unchanged,
      missing declared column raises with zero batches, malformed file
      raises naming path, batching flushes multiple batches.
- [ ] 3.4 Write `tests/test_sftp_connector.py` with a fake SFTP client
      (`listdir_attr`/`open`/`close`) and in-memory parquet/jsonl/csv
      fixtures covering the five required cases (populated window via
      `assert_connector_contract`, empty window, idempotent rerun, error
      handling for missing extra/bad config/connection failure, schema
      drift: added source column leaves the stream unchanged and declared
      column missing raises naming stream/column with zero batches) plus
      mtime boundaries, deterministic ordering, format dispatch, config
      precedence, read-only call surface, and batching — verify
      `pytest tests/test_sftp_connector.py` passes.

## 4. Contract gate and dependencies

- [ ] 4.1 Register an `SftpConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, monkeypatching the
      connection seam with a fake serving one file inside the canonical
      window — verify the gate collects `SftpConnector` and its
      canonical-window contract passes.
- [ ] 4.2 Add `sftp = ["paramiko>=5.1.0"]` to
      `[project.optional-dependencies]`, add the extra to `all`, and add
      `"paramiko>=5.1.0"` to `dev` in `pyproject.toml` — verify the file
      parses and the extra name matches the missing-extra error naming
      `balt-etl[sftp]`.

## 5. Docs

- [ ] 5.1 Expand `src/balt/connectors/sftp/README.md` (install
      `pip install "balt-etl[sftp]"`, the `BALT_SFTP_*` variables including
      key-file auth and `BALT_SFTP_KNOWN_HOSTS`, stream binding with
      `directory`/`pattern`/`format`, mtime window semantics, read-only
      guarantee, usage snippet with `ExtractWindow`) and seed
      `CHANGELOG.md` with the initial revision entry — verify the README's
      usage snippet imports names that exist and names the env vars
      implemented in task 2.1.

## 6. Verification gates

- [ ] 6.1 `ruff check src tests` passes.
- [ ] 6.2 `pyrefly check src tests` passes.
- [ ] 6.3 `pytest -m "not integration"` passes.

## Workflow follow-up

- Archive the change (`openspec archive add-sftp-connector`) after
  implementation review, and verify
  `openspec/specs/connectors/sftp/spec.md` exists afterwards.
