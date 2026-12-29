# Storage Backends

The Helios FHIR Server supports several storage backend configurations. Set `HFS_STORAGE_BACKEND` to choose one.

## Available Backends

| Mode | `HFS_STORAGE_BACKEND` value | Description |
|------|-----------------------------|-------------|
| SQLite (default) | `sqlite` | Zero-config, file or in-memory. Built-in FTS5 full-text search. |
| SQLite + Elasticsearch | `sqlite-elasticsearch` or `sqlite-es` | SQLite for CRUD, Elasticsearch for search |
| PostgreSQL | `postgres` or `pg` or `postgresql` | PostgreSQL-native full-text search (tsvector/tsquery) |
| PostgreSQL + Elasticsearch | `postgres-elasticsearch` or `pg-es` | PostgreSQL for CRUD, Elasticsearch for search |
| S3 | `s3` | Object storage for CRUD, versioning, history, and bulk ops. No search. |
| S3 + Elasticsearch | `s3-elasticsearch` or `s3-es` | S3 for CRUD, Elasticsearch for search |
| Cassandra | `cassandra` | Apache Cassandra for CRUD (in development: CRUD, vread and batch work). Search on token, date and URI parameters works. |

## Running with Each Backend

### SQLite (default)

```bash
./hfs
# or with explicit file path
HFS_DATABASE_URL=./my-fhir.db ./hfs
```

On Unix, a SQLite database file the server creates is owner-only (`0600`), and SQLite gives its `-wal` and `-shm` files the same mode; a directory the server creates to hold a database is `0700`. The same holds when the database is named by a symbolic link whose target does not exist yet, or by a `file:` URI; a URI with `mode=ro` or `mode=rw` creates nothing. An existing database file or directory keeps its mode, so when upgrading an existing deployment run `chmod 600` on the database and its `-wal` and `-shm` files yourself. When one of those files is readable or writable by group or others, the server logs one warning at startup with the path and the mode, and leaves the mode as it is; if another account reads the file on purpose, ignore the warning. The bulk-export job store `bulk_export.db` is the exception: an existing one is tightened to `0600` at every start.

### SQLite + Elasticsearch

```bash
HFS_STORAGE_BACKEND=sqlite-elasticsearch \
HFS_ELASTICSEARCH_NODES=http://localhost:9200 \
  ./hfs
```

### PostgreSQL

```bash
HFS_STORAGE_BACKEND=postgres \
HFS_DATABASE_URL="postgresql://user:pass@localhost:5432/fhir" \
  ./hfs
```

### PostgreSQL + Elasticsearch

```bash
HFS_STORAGE_BACKEND=postgres-elasticsearch \
HFS_DATABASE_URL="postgresql://user:pass@localhost:5432/fhir" \
HFS_ELASTICSEARCH_NODES=http://localhost:9200 \
  ./hfs
```

### S3

The S3 backend requires building with the `s3` feature flag:

```bash
cargo build -p helios-hfs --features s3
```

```bash
HFS_STORAGE_BACKEND=s3 \
HFS_S3_BUCKET=my-fhir-bucket \
AWS_PROFILE=your-aws-profile \
AWS_REGION=us-east-1 \
  ./hfs
```

Standard AWS credential chain applies (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, instance profiles, etc.). For S3-compatible endpoints (e.g., MinIO), set `HFS_S3_ENDPOINT` and `HFS_S3_FORCE_PATH_STYLE=true`.

#### Tenancy on S3

By default every tenant lives in the one `HFS_S3_BUCKET` under its own key
prefix (`prefix-per-tenant`), the same shared-storage model as the other
backends. S3 can instead give each tenant a dedicated bucket, with its own
bucket policy, lifecycle rules, encryption key or region:

```bash
HFS_STORAGE_BACKEND=s3 \
HFS_S3_TENANCY=bucket-per-tenant \
HFS_S3_TENANT_BUCKETS="default=hfs-default,acme=hfs-acme,globex=hfs-globex" \
HFS_S3_SYSTEM_BUCKET=hfs-system \
  ./hfs
```

The buckets must already exist (startup checks each one with `HeadBucket`),
every tenant needs its own, and `HFS_DEFAULT_TENANT` must be mapped. The
mapped tenants are the provisioned tenants: they are registered and seeded at
startup, and `POST /admin/tenants` refuses an id that is not in the map (add
it and restart). `HFS_S3_SYSTEM_BUCKET` holds what belongs to no tenant: the
tenant registry, `/_user/settings`, web login sessions, the `$bulk-submit`
worker index and the `__system__` tenant's AuditEvents. It is optional, but
without it those endpoints answer `501`, login sessions stay in process, and a
database audit sink needs its own `HFS_AUDIT_S3_BUCKET`.

#### Keyspace layout on S3
**S3 keyspace layout (`HFS_S3_KEYSPACE_LAYOUT`).** Each tenant has one layout, `v1` or `v2`, recorded in a marker object `history/_keyspace.json` (`{"layout":2}`). The variable only decides the layout of a tenant that has no marker and no data yet; a tenant that already holds objects without a marker is always `v1`, and a stamped marker always wins, so changing the variable never moves existing data. `v2` stores `resources/{type}/{h2}/{id}/…` and `history/type/{type}/{h2}/…` with `h2 = hex(sha256(id))[0..2]` (256 sub-prefixes) and drops the tenant-wide `history/system/` index (system history is served from `history/type/`), so each write does 3 PUTs instead of 4. The layout of a tenant is immutable: there is no migration, and `purge_tenant_data` keeps the marker. To change it, stop every instance and delete the tenant's prefix by hand. `v2` requires every instance that writes the bucket to run a build that reads the marker and to use the same setting; an older binary ignores the marker and would write `v1` keys into a `v2` tenant, leaving them unreachable. Opt-in: the default is `v1`.

#### Read concurrency on S3
**S3 read concurrency (`HFS_S3_SCAN_CONCURRENCY`).** The `GetObject` requests behind SQL-on-FHIR scans and by-id reads (`$sql-run`, live previews, SQL Query, `$sql-export`), type counts, conditional-create and SearchParameter scans, and `_history` draw on one budget per S3 store, 32 by default. Concurrent requests share it instead of each fanning out on its own, so four previews at once no longer mean 4 x 32 GETs; one request alone still uses up to the whole budget, so a single scan behaves as it always has. Lower it on a high-latency link or one that resets connections under load (`failed to collect object body` or `DispatchFailure` errors during several parallel previews), and raise it for a bucket close to the server. It applies to both `s3` and `s3-elasticsearch`. Writes (startup seeding, bulk writes) and FHIR bulk `$export` keep their own fan-out and are not counted against it. The budget is shared with the reads some writes make (the SearchParameter overlay reload after a SearchParameter write, and a conditional create's match scan), so with many concurrent SQL-on-FHIR scans those writes can wait for permits. The value is also each scan's fan-out width, so a large value raises how many object bodies one scan can hold in memory at once. A value that is not a whole number of at least 1 fails startup.

### S3 + Elasticsearch

```bash
HFS_STORAGE_BACKEND=s3-elasticsearch \
HFS_S3_BUCKET=my-fhir-bucket \
HFS_ELASTICSEARCH_NODES=http://localhost:9200 \
AWS_PROFILE=your-aws-profile \
AWS_REGION=us-east-1 \
  ./hfs
```

### Cassandra

The Cassandra backend is in development: create, read, update, delete, PATCH, vread, conditional read and batch work, and search answers the unfiltered search, `_id`, `_lastUpdated`, token, date and URI parameters; history, transactions and conditional create, update, delete and patch answer `501 Not Implemented` until they land. Build with the `cassandra` feature; without it, `HFS_STORAGE_BACKEND=cassandra` fails at startup.

```bash
cargo build -p helios-hfs --features cassandra
HFS_STORAGE_BACKEND=cassandra \
HFS_CASSANDRA_CONTACT_POINTS=127.0.0.1:9042 \
  ./target/debug/hfs
```

| Variable | Default | Description |
|----------|---------|-------------|
| `HFS_CASSANDRA_CONTACT_POINTS` | `127.0.0.1:9042` | Comma-separated `host:port` list |
| `HFS_CASSANDRA_KEYSPACE` | `helios` | Keyspace holding the ten tables |
| `HFS_CASSANDRA_LOCAL_DC` | `helios-dc1` | Data centre whose nodes serve every request |
| `HFS_CASSANDRA_USERNAME`, `HFS_CASSANDRA_PASSWORD` | unset | `PasswordAuthenticator` credentials; set both or neither |
| `HFS_CASSANDRA_POOL_SIZE` | `2` | Connections per local node |
| `HFS_CASSANDRA_CONNECT_TIMEOUT_MS` | `5000` | Bound on opening the session and each connection. Keep it below `HFS_CASSANDRA_REQUEST_TIMEOUT_MS`: with the two equal, startup can fail while one node of three is down. The defaults leave room for a second attempt. A value not shorter than `HFS_CASSANDRA_REQUEST_TIMEOUT_MS` fails startup. |
| `HFS_CASSANDRA_REQUEST_TIMEOUT_MS` | `10000` | The backend's own deadline for one statement. It must be longer than `HFS_CASSANDRA_CONNECT_TIMEOUT_MS`, or startup fails. The sweeper grace must be at least twice it, whether or not the sweeper is enabled: with the default grace, a value above `15000` fails startup. |
| `HFS_CASSANDRA_SWEEPER_ENABLED` | `true` | Whether this hfs process starts the index sweeper with the server (one per process, stopped on shutdown). When `false`, it logs that its sweeper is off, and it does not finish its own writes whose version or index rows failed: another hfs process with the sweeper on, sharing the keyspace, finishes them, or this one's startup scan after a restart with the sweeper on, while the intent rows last (24 h). A panic in the sweeper does not stop it: it is logged at `error` and counted in `hfs_background_task_panics_total{task="cassandra_index_sweeper"}`. A write whose replay panicked is tried again, every 5 minutes after the third try, until 24 h after the write, so a cause that goes away needs no restart. A counter that keeps rising, with repeated `error` lines, is a bug to report: the write stays out of search, and after 24 h the sweeper drops it. If the startup scan itself panicked, its `error` line says that the rest waits for a restart. |
| `HFS_CASSANDRA_SWEEPER_POLL_INTERVAL_MS` | `5000` | Pause between two polls of pending_index_writes. |
| `HFS_CASSANDRA_SWEEPER_GRACE_MS` | `30000` | How old an intent must be before the sweeper takes it: at least twice the request timeout, under one hour, and not under the poll interval. |
| `HFS_CASSANDRA_SEARCH_MAX_CANDIDATES` | `100000` | Distinct candidates one search page or one filtered count point-reads at most; past it the search answers 422 `TooManyResults`, never a partial page or count, except that a `_total=accurate` or `estimate` count past it serves the page without `Bundle.total` (ADR-aacruzgon-0108). At least 1; an `_id` list longer than it is refused (ADR-anastasiabryz-0002). REST refuses a search request with more than 512 values first, with 400 (HeliosSoftware/hfs#3287), so an `_id` list in a request reaches the cap only when the cap is set below 512; ids the server resolves itself (`_has`, a chain, `_list`, `_in`) are not counted in the 512. |

An invalid value fails startup.

- **The schema is applied separately.** The server never creates the keyspace or the tables; at startup it only checks that the ten tables exist. Apply `docs/Cassandra/schema/keyspace-single-node.cql` and then `docs/Cassandra/schema/schema.cql` with `cqlsh` once, before the first start.
- **Reload a keyspace written before index writes.** A resource written before roadmap row 5.1 (`docs/Cassandra/development-roadmap.md`) has no token, date or URI rows until its next write, so search would miss it. Drop and reload every keyspace written before row 5.1, from its resources' source files, through the running server before search is enabled (see `crates/persistence/README.md`, "Keyspaces written before index writes"). The reload writes each resource as new, so the dropped keyspace's earlier versions are not kept, and a resource with no source file is lost; keep a copy of any keyspace you cannot reload (for example `nodetool snapshot`).
- **No database audit sink.** The Cassandra backend does not store AuditEvents, so `HFS_AUDIT_BACKEND=database` fails at startup. Use `file` or `cloudwatch`.
- **Standalone only.** There is no Cassandra + Elasticsearch mode.
- **No SQL-on-FHIR.** The backend has no in-database SQL-on-FHIR runner, so the server turns SQL-on-FHIR off at startup with a warning, and `$viewdefinition-run` and `$sql-run` answer `501`. Setting `HFS_SOF_ENABLED=true` explicitly fails startup.
- **No per-user settings, login-session store, bulk export, bulk submit, `$purge` or `$reindex`.** Those endpoints answer `501`, and web login sessions are held in process.

## Choosing a Backend

| Use case | Recommended backend |
|----------|---------------------|
| Development / local testing | SQLite |
| Small production deployment | SQLite or PostgreSQL |
| Production with robust search | SQLite/PostgreSQL + Elasticsearch |
| Archival / bulk analytics | S3 |
| Large-scale with full FHIR search | S3 + Elasticsearch |
