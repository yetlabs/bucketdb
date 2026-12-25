<img src="assets/bucketdb.svg" alt="BucketDB" width="120">

# BucketDB

**A Postgres database that lives in a bucket (S3, R2, Google Cloud Storage), served by a sidecar.**

BucketDB runs beside your app (a container, a VM, a Lambda extension) and speaks the
Postgres wire protocol on `localhost`. Your app connects with the driver and ORM it
already uses (pgx, GORM, psql, Prisma...) and writes Postgres SQL. Underneath, the
database is a set of immutable objects in a bucket: there is no database server to
run, patch, scale or pay for while idle. Many sidecars can serve the same database;
the bucket's conditional writes order their commits.

The same sidecar speaks Redis too, on a second port: keys with TTLs for sessions,
flags and locks, kept in a table of the same database, so in the same bucket.

<p align="center">
  <img alt="How BucketDB works" src="assets/architecture.png" width="100%">
</p>

Inside, one small binary (4.7 MB on macOS, ~5 MB static for Linux):

```
Postgres wire ──▶ sqlparser AST ──▶ rewritten for SQLite ──▶ SQLite ──▶ VFS ──▶ S3
   (pg.rs)          (sql.rs)          (sql.rs, types.rs)               (vfs.rs, store.rs, bucket.rs)
```

SQLite is the executor nobody sees: it plans and runs the queries, but the app never
writes SQLite SQL and never sees a SQLite file. The VFS turns SQLite's file into
pages fetched from the bucket and cached, and a commit into new objects plus one
conditional swap of the manifest.

**Good for** read-mostly databases and modest write rates: APIs over reference data,
per-tenant or per-app databases, functions that need SQL without a server.
**Not for** high write throughput: every commit is two S3 PUTs (~20-50 commits/s on
AWS S3 across all sidecars of a database, about one on R2 and Google).

## Install

Each `v*` tag publishes static binaries (Linux built against musl, so no libc to
match) to the [releases](https://github.com/yetlabs/bucketdb/releases):

```sh
# linux-amd64, linux-arm64, darwin-amd64, darwin-arm64
curl -fsSLo bucketdb https://github.com/yetlabs/bucketdb/releases/latest/download/bucketdb-linux-arm64
chmod +x bucketdb
```

And an image, `ghcr.io/yetlabs/bucketdb` (linux/amd64 and linux/arm64), that holds
the binary and nothing else: `FROM scratch`, ~5 MB, the TLS roots compiled in.

```sh
docker run --rm -p 5432:5432 -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e BUCKETDB_S3_REGION \
  ghcr.io/yetlabs/bucketdb serve --host 0.0.0.0 s3://my-bucket/app
```

As a sidecar (a Kubernetes pod, an ECS task) the default `127.0.0.1` is the one to
keep: the app shares its network. In a Lambda container image, copy it in as an
extension:

```dockerfile
COPY --from=ghcr.io/yetlabs/bucketdb:latest /bucketdb /opt/extensions/bucketdb
```

## Quick start

```sh
cargo build --release
export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=...   # BUCKETDB_S3_ENDPOINT for MinIO...

bucketdb import app.sqlite s3://my-bucket/app     # or: bucketdb create s3://my-bucket/app
bucketdb serve s3://my-bucket/app                 # postgres://localhost:5432/app, redis://localhost:6379
psql postgres://postgres@localhost:5432/app -c 'select count(*) from users'
```

## Layout in the bucket

```
<db>/manifest.json            version, page size and count, base, chunks, segments, synced
<db>/base/<id>/<chunk:08>     the imported file (or a compaction's rewrite), 256 pages each
<db>/seg/<version:012>-...    the pages one commit changed
```

- **Read**: a transaction takes a snapshot of the manifest when it starts (checked
  with the bucket at most every `BUCKETDB_STALENESS_MS`, a 304 when unchanged). A page
  is in the newest segment that lists it, else in the base; it is fetched with a
  ranged GET (16 pages of read-ahead from the base) and kept in a cache. Objects
  never change, so a cached page is never stale.
- **Write**: SQLite is built with `SQLITE_ENABLE_BATCH_ATOMIC_WRITE` and the VFS
  claims `SQLITE_IOCAP_BATCH_ATOMIC`, so a commit hands its pages over in one batch.
  The VFS writes them as a segment, then PUTs the manifest with `If-Match` on the
  ETag the transaction started from. When another commit got there first, the
  transaction is replayed over it if the winner wrote none of the pages this one
  read or wrote (page 1's counters are merged; a schema change never is). Otherwise
  it gets `40001 serialization_failure` and runs again, as ORMs do on their own. A
  commit the bucket did not confirm (an S3 error, an answer that never came) gets
  `08007`: it may be there or not, and running it again is the client's call. To
  know what a transaction read, each one sees its own change counter in page 1, so
  SQLite drops its page cache at every start and every page comes through the VFS
  (from BucketDB's cache). A
  transaction too big for SQLite's cache spills to a local rollback journal; then the
  sync of the main file commits (a rollback's playback, equal to the snapshot, sends
  nothing).
- **Compaction**: once the manifest lists `BUCKETDB_COMPACT_SEGMENTS` segments, a
  sidecar folds them into the chunks they touch, written anew under a prefix of its
  own, and swaps the manifest (commits that land meanwhile are kept). The objects it
  replaced are listed as retired and deleted by a later compaction once older than
  `BUCKETDB_GRACE_SECONDS`, so a transaction still reading them is safe.
- **Cache**: pages in memory (sharded CLOCK, `BUCKETDB_CACHE_MB`), and on local disk when
  `BUCKETDB_DISK_CACHE_DIR` is set (Lambda's `/tmp`), bounded by `BUCKETDB_DISK_CACHE_MB`.
- **Locks** are per process: readers never wait (they read their snapshot), one
  connection at a time writes. Between sidecars, the manifest's conditional PUT is all.

## The Postgres side

- Protocol v3: startup (trust, or a cleartext password with `BUCKETDB_PASSWORD`),
  simple queries, and the extended protocol drivers use (Parse/Bind/Describe/Execute/
  Sync/Close/Flush), with binary parameters and results for bool, int2/4/8,
  float4/8, numeric, text, bytea, date, timestamp(tz), uuid, json(b); portals with
  a row limit (PortalSuspended); savepoints, and ROLLBACK TO leaving an aborted
  transaction as Postgres does.
- SQL: parsed by sqlparser (Postgres dialect) and printed back for SQLite. Rewritten:
  casts (`::text`, `CAST`), `ILIKE`, `public.` names, `FOR UPDATE`, CREATE TABLE's
  types and serial keys (to `INTEGER PRIMARY KEY`), expression defaults, index
  methods, ALTER TABLE ADD COLUMN, ADD CONSTRAINT UNIQUE (a unique index);
  unnamed select-list expressions get Postgres' names (`count`, the cast operand's).
  `$1` stays: SQLite takes it as a parameter. RETURNING and ON CONFLICT are SQLite's
  own. SET, SHOW, DISCARD, CREATE EXTENSION are session-level no-ops; ALTER COLUMN
  TYPE / SET DEFAULT are no-ops too (SQLite columns are typeless). Also rewritten:
  DISTINCT ON, NULL ordering, `DELETE ... USING`, TRUNCATE, an ALTER TABLE of several
  operations, generated columns, `interval` arithmetic, date_trunc, extract, regular
  expressions, the jsonb operators and functions, percentile_cont/disc, unaccent.
- Sequences (`nextval`, `currval`, `setval`, `CREATE SEQUENCE`) and functions of one
  `LANGUAGE sql` expression, expanded where they are called. Unlike Postgres, a
  `nextval` rolled back with its transaction gives its number back.
- Isolation is SERIALIZABLE unless asked: a transaction keeps one snapshot, and may get
  `40001`. `BUCKETDB_ISOLATION="read committed"`, `BEGIN ISOLATION LEVEL READ COMMITTED`
  or `SET default_transaction_isolation` give Postgres' default: each statement until
  the first write sees what is committed by then, and a write waits for the other
  writer of the same sidecar in place of failing. Between sidecars `40001` is still
  possible. `FOR UPDATE` takes the sidecar's one write lock, not the rows'.
- Catalogs: per-connection views of `information_schema` (tables, columns,
  table_constraints, constraint_column_usage) and `pg_catalog` (pg_class,
  pg_attribute, pg_attrdef, pg_index, pg_constraint, pg_type, pg_namespace,
  pg_database, pg_indexes...) over SQLite's schema, with format_type(),
  pg_get_indexdef(), pg_get_constraintdef() and the `~` operators: what GORM's
  AutoMigrate reads, and psql's `\l`, `\dn`, `\d`, `\dt`, `\di`, `\d table` and
  `\d+ table` (columns, defaults, indexes, foreign keys both ways). Indexes take
  Postgres' names (`t_pkey`, `t_col_key`); there are no triggers, policies or
  partitions to show. Tables named `bucketdb_*` are BucketDB's own: left out of
  the catalogs (so out of `\dt` and AutoMigrate), still readable with SQL.
- Types: a column keeps its Postgres type as its declared type; that decides the OID.
  Booleans are 1/0, timestamps UTC text, so they sort as they compare. A parameter's
  type comes from the column it meets (`col = $1`, `IN`, `BETWEEN`, INSERT, UPDATE
  SET, ON CONFLICT DO UPDATE SET, LIMIT/OFFSET).
- Functions SQLite lacks: now(), version(), current_schema(), current_database(),
  lpad, rpad, left, right, gen_random_uuid(), pg_sleep.
- Timestamps with an offset are stored in UTC.

Tested with GORM over pgx: a Go API, unchanged, answers byte for byte as on a
regular server over a 38 GB database; `tests/gorm` runs AutoMigrate
(create, no-op, add column), CRUD, Preload, a nested transaction (savepoint),
numeric, timestamptz, uuid defaults, ILIKE, LIMIT/OFFSET.

## The Redis side

`serve` opens a second port, 6379 (`--redis-port`, `REDIS_PORT`; 0 turns it off),
over the same database. RESP2, so redis-cli, go-redis, redis-py and the like:

- Keys live in `bucketdb_kv`, a table of the database: a write command is
  committed in the bucket before its reply, as an SQL commit is. The table stays
  out of the catalogs (`\dt`, AutoMigrate) but SQL can read it.
- Group commit: write commands go through one writer per database, each in a
  savepoint of its own, and those that arrive while a commit is out to the bucket
  go out together in the next one. One connection writes at the pace of one commit;
  many write about as many times faster, at the latency of about two commits.
  With S3's latency simulated over MinIO (a commit ~95 ms), 16 connections doing
  `SET` wrote 104 keys/s (p99 221 ms) where one commit per command gave 10 (p99
  22 s). A commit carries at most 1024 commands, and half of `BUCKETDB_MAX_TXN_MB`
  of arguments.
- Expiry is by time: every read filters on the key's `expires_at`, so a key is
  gone the moment it expires, and a read never writes. The clock is the sidecar's;
  across sidecars TTLs are as exact as their clocks are in step.
- The rows of expired keys are deleted every `BUCKETDB_REDIS_SWEEP_SECONDS` (60;
  0: never), up to 1000 a commit, through the same writer. A read finds first
  whether there are any, so a database where nothing expires is never written.
- A write that loses its commit to another sidecar runs again on its own, with the
  rest of its commit (a client never sees a 40001); after 8 tries it answers
  `TRYAGAIN`. `INFO` shows the selected database's `bucketdb_commits`,
  `bucketdb_writes` and `expired_keys` (rows swept).
- Commands: `GET`, `SET` (`EX PX EXAT PXAT NX XX KEEPTTL GET`), `SETNX`, `SETEX`,
  `PSETEX`, `GETDEL`, `GETEX`, `MGET`, `MSET`, `MSETNX`, `DEL`, `UNLINK`, `EXISTS`,
  `TYPE`, `STRLEN`, `APPEND`, `INCR`, `DECR`, `INCRBY`, `DECRBY`, `INCRBYFLOAT`, `EXPIRE`,
  `PEXPIRE`, `EXPIREAT`, `PEXPIREAT` (`NX XX GT LT`), `TTL`, `PTTL`, `PERSIST`,
  `EXPIRETIME`, `PEXPIRETIME`, `DBSIZE`, `SCAN` (`MATCH COUNT TYPE`), `KEYS`,
  `RENAME`, `RENAMENX`, `RANDOMKEY`, `FLUSHDB`; hashes: `HSET`, `HMSET`, `HSETNX`,
  `HGET`, `HMGET`, `HDEL`, `HGETALL`, `HKEYS`, `HVALS`, `HLEN`, `HEXISTS`,
  `HSTRLEN`, `HINCRBY`, `HINCRBYFLOAT`, `HSCAN` (`MATCH COUNT NOVALUES`);
  transactions: `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH`; and `PING`,
  `ECHO`, `AUTH` (`BUCKETDB_PASSWORD`), `HELLO 2`, `SELECT n` (the nth database
  served), `CLIENT`, `INFO`, `QUIT`; `COMMAND DOCS` and `COUNT` say these, so
  redis-cli's help, hints and Tab complete what it speaks, and nothing else.
- A hash's fields live in `bucketdb_kv_hash`, its type and TTL in its key's row,
  so it expires, is renamed, swept and deleted as any key; one left with no
  fields is deleted.
- `SCAN` walks the keys in byte order from where it stopped, so a key present
  from start to end comes back exactly once. Cursors are kept by the sidecar
  (the last 10,000), and any of its connections may go on with one. A pattern's
  literal prefix (`session:*`) reads only that range of keys; `KEYS` too.
- Lists: `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LRANGE`, `LREM`, `LTRIM`, `LMOVE`,
  `BLPOP`, `BRPOP` and the rest of them, kept in the database, so a queue survives.
  Pub/sub: `SUBSCRIBE`, `PSUBSCRIBE`, `PUBLISH`, `PUBSUB`, inside one sidecar.
- `EXEC` runs its queued commands in one transaction, one commit, each in a
  savepoint: one that fails leaves the others, as in Redis; a command refused when
  queued (unknown, wrong arity) discards them all (`EXECABORT`). `WATCH` keeps a
  fingerprint of each key and `EXEC` compares them inside its transaction, so
  optimistic locking holds across connections and sidecars; unlike Redis, a key
  changed and changed back reads as unchanged.
- Under `serve --at`, reads work and writes get `READONLY`, and keys expire as
  they had at that moment: the one given, or the version's commit for an id.

Tested with go-redis v9, unchanged (`tests/redis`): its handshake, strings with
TTLs, a lock, a pipeline, `MULTI`/`EXEC`, `WATCH` from 8 goroutines at once,
hashes, `SCAN` and expiry, against a sidecar on MinIO.

It is a durable key-value store, not a cache: a write costs what a commit costs
(two PUTs, tens of milliseconds on S3), and writes share the database's commits
with SQL. Reads come from the page cache. A key read soon after a write on another
sidecar may lag by up to `BUCKETDB_STALENESS_MS`.

## Use

A database in the bucket is always written `s3://bucket/path`, `r2://bucket/path` or
`gs://bucket/path`; any other argument is a local file.

### Which bucket

The address says which cloud it is, and one sidecar may serve databases of several.
Each implements `Bucket` (`crates/storage/src/bucket.rs`) in a file of its own, with
what sets it apart:

| | set | what differs |
|---|---|---|
| `s3://` | `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `BUCKETDB_S3_REGION`; `BUCKETDB_S3_ENDPOINT` for MinIO and the like | commits over `If-Match` |
| `r2://` | `R2_ACCOUNT_ID`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY`; `BUCKETDB_R2_ENDPOINT` for a jurisdiction | one write a second to a key; no versions, so [no past](#its-past) |
| `gs://` | `GCS_ACCESS_KEY_ID`, `GCS_SECRET_ACCESS_KEY` (an [HMAC key](https://cloud.google.com/storage/docs/authentication/hmackeys)); `GOOGLE_CLOUD_PROJECT` for `create` to make the bucket | one write a second to a key; commits over the object's generation, as `If-Match` is for reads there |

`r2://` and `gs://` take the `AWS_*` keys when their own are not set, and an `s3://`
address whose endpoint is Cloudflare's or Google's is treated as theirs.

A commit writes the manifest, so on R2 and Google a database takes about one commit a
second: past that the bucket answers 429, and the commit waits for its turn, up to 20
seconds. They suit a database read much and written little; one written often wants S3.

```sh
export BUCKETDB_S3_ENDPOINT=http://127.0.0.1:9100   # omit for AWS
export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=...

bucketdb import data/app.sqlite s3://bucket/app      # upload a SQLite file as a database
bucketdb create s3://bucket/app                      # or start an empty one
bucketdb serve --port 5432 s3://bucket/app           # postgres://localhost/app
bucketdb serve --create s3://bucket/app              # an empty one first, where none is
bucketdb compact s3://bucket/app                     # fold the segments now
```

### Updating from a file

For a database refreshed from outside (a monthly dump, say) rather than by an app:

```sh
bucketdb export s3://bucket/app published.sqlite     # download, and pin that version
cp published.sqlite updated.sqlite                   # change the copy with SQLite
sqlite3 updated.sqlite < changes.sql
bucketdb upsert published.sqlite updated.sqlite s3://bucket/app
bucketdb import --replace rebuilt.sqlite s3://bucket/app   # or swap the whole file
```

`upsert` compares the two files page by page and commits only the pages that differ,
as one version, reading nothing from the bucket. The manifest records the SHA-256 of
the file the bucket equals (`synced`, set by import, export and upsert); upsert
refuses a base that is not that file, and any commit through a sidecar clears it.
The copy must be changed in place (SQL on it): a file built anew lays its pages out
anew and differs everywhere. `import --replace` uploads a new base and swaps the
manifest; readers move at their next transaction, and the old objects go after the
grace period. `export` downloads the whole database: free inside AWS in the bucket's
region, not from outside it.

Tuning: `BUCKETDB_CACHE_MB` (64), `BUCKETDB_READAHEAD` (16 pages),
`BUCKETDB_STALENESS_MS` (1000), `BUCKETDB_CHUNK_PAGES` (256),
`BUCKETDB_DISK_CACHE_DIR`, `BUCKETDB_DISK_CACHE_MB` (1024),
`BUCKETDB_COMPACT_SEGMENTS` (100), `BUCKETDB_GRACE_SECONDS` (600), `BUCKETDB_REPLAY` (on),
`BUCKETDB_LOG`.

Isolation: `BUCKETDB_ISOLATION` (serializable; or read committed).

Limits: `BUCKETDB_MAX_CONNECTIONS` (64; one more gets `53300`), `BUCKETDB_MAX_TXN_MB`
(256; a transaction writing more gets `54000` and rolls back, instead of growing
memory).

### Its past

With the bucket's versioning on (S3 and Google; R2 has none), it keeps every manifest a commit replaced and every
object a compaction deleted: each commit is a version to look at again, export, or
go back to, for as long as the bucket's lifecycle keeps old versions.

```sh
bucketdb versions --limit 20 s3://bucket/app          # as JSON: id, at, version, bytes
bucketdb serve --at 2026-11-14T20:00:00Z s3://bucket/app   # read only, as it was then
bucketdb export --at <id> s3://bucket/app then.sqlite
bucketdb restore --at 2026-11-14T20:00:00Z s3://bucket/app
```

`--at` takes a version's id or a moment (RFC 3339): the newest version committed by
then. A version served with `--at` is read only (a write gets `25006`) and never
newer; what a compaction deleted is read from its kept version. `restore` writes the
version to a file and uploads it as a new base, as `import --replace` does: sidecars
move to it at their next transaction, and one under way when it lands runs again.
On S3 the key needs `s3:ListBucketVersions` and `s3:GetObjectVersion` besides the usual.

## AWS Lambda

BucketDB runs as an external extension: put the binary at `/opt/extensions/bucketdb`
(a layer, or `COPY` in a container image) and set `BUCKETDB_DATABASES=s3://bucket/app` plus the
S3 variables (in AWS, the function role's credentials are already in the environment).
Lambda starts it before the function with no arguments; it opens `127.0.0.1:5432`,
then registers with the Extensions API (for `SHUTDOWN` only), and only then does the
function's init go on. Between invocations it is frozen with the function; on
shutdown there is nothing to flush, a commit is in the bucket before the app hears of it.

It shares the function's memory, so in Lambda the defaults follow
`AWS_LAMBDA_FUNCTION_MEMORY_SIZE` (any of them can still be set):

| | default in Lambda (1024 MB function) |
|---|---|
| page cache | a quarter of the memory (256 MB) |
| a transaction's writes | a quarter (256 MB) |
| connections | one per 32 MB, 8 to 64 (32), ~2 MB of SQLite cache each |
| disk cache | `/tmp/bucketdb/cache`, half of `/tmp`'s free space |
| placeholders, temp files | `/tmp/bucketdb/db`, `TMPDIR=/tmp` |

The disk cache is not a copy of the database: one sparse file per bucket object,
holding only the pages read, and wiped when the extension starts.

Or build it for Lambda yourself (arm64; use an amd64 machine or `--platform` for x86_64):

```sh
podman run --rm -v $PWD:/src -w /src rust:1-alpine sh -c 'apk add musl-dev && cargo build --release'
```

Tested in the Lambda runtime interface emulator (`public.ecr.aws/lambda/python:3.12`,
BucketDB in `/opt/extensions`, pg8000 in the function) over the 38 GB CNPJ
database in MinIO: init 53 ms, first lookup 36 ms, cached 0.4 ms, BucketDB's RSS 7 MB.

`cargo build --release`: opt-level s, fat LTO, stripped.

## Development

```sh
make check    # clippy (pedantic), rustdoc, tests, rustfmt: what CI runs
make gorm     # GORM over pgx, end to end, against a local MinIO
make redis    # go-redis, end to end, against a sidecar's Redis port (REDIS_URL)
make stress   # load and integrity, with a failing bucket and killed sidecars (needs minio, sqlite3)
```

`run-local.sh` starts a local MinIO and serves a database from it on :5460.
See [AGENTS.md](AGENTS.md) for the conventions (English, Conventional Commits).

## Not yet

- Redis: sets and sorted sets, `FLUSHALL`, Lua.
- Redis pub/sub between sidecars: it is in memory, so a message reaches the connections
  of the sidecar it was published on. In Lambda each instance has its own, frozen
  between invocations: use a service of the cloud's there (SQS, API Gateway WebSocket).
- `varchar(n)` does not limit the length. A numeric keeps no scale: `1.50` reads `1.5`.
- CHECK constraints in `\d table`, and psql's other `\d` commands (functions, types, roles).
- Arrays, COPY, LISTEN/NOTIFY, generate_series, to_char, LATERAL, plpgsql, triggers,
  `AT TIME ZONE` other than UTC, DISTINCT ON with `*` over a join.
- A foreign key or check added with ALTER TABLE is accepted but not enforced
  (SQLite only takes constraints in CREATE TABLE); one in CREATE TABLE is.
- A transaction that started before a compaction cannot be replayed after it: it
  conflicts and runs again. A schema change conflicts with every concurrent commit.
- A transaction's pages are held in memory until commit (bounded by
  `BUCKETDB_MAX_TXN_MB`).
- Unix only; tested against MinIO, and against buckets in memory that behave as R2 and
  Google document; not yet on a bucket of theirs, but for the signature, which Google's
  servers work out the same. Commits are not grouped, which R2 and Google would need to
  take more than one a second.
