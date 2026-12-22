# Initial Code Assessment

Full-project review of Harry — Performance Scraper for Oracle Database,
carried out on 2026-12-10 against the HARM feature branch as it stood before
release v0.6.0. Verified at the time with `go build`, `go vet`, `go test` and
`go test -race`; all were clean.

Items fixed since the review are marked **[SOLVED]**. The work was squash
merged into `main` as release **v0.6.0 HARM**, so individual branch commits
are not reachable from `main` and the release is the durable reference.
Everything else is still open and is kept here as the backlog.

`IMPROVEMENTS.md` was deleted after this review. Its single proposal
(serialize queries per Oracle database) had already been implemented in
`scrapeDatabaseSamples`, and its description of the current behaviour — a
goroutine per metric per database — had stopped being true, so it was
misleading rather than merely stale.

HARM is reviewed separately in `harm_assessment.md`; data masking and PCI DSS
scope in `privacy_assessment.md`.

**Status lives in `../TODO.md`, not here.** This is a dated report: a `[SOLVED]`
entry records how something was fixed, and open findings are tracked as a
single list in `../TODO.md`. This file changes only to correct a factual error.

## Overall verdict

The codebase is well engineered. The things that are usually wrong in a scraper
are right here: a single serialized owner for connection recovery (DCD), an
explicit quarantine state machine, a process-wide gate on physical OCI
connection creation, counter deltas that refuse to manufacture workload when
`GV$SQLSTATS` cursors age out, advisory-lock HA that correctly never re-acquires
a stacking session lock, and `SECURITY DEFINER` functions with a pinned
`search_path`. Splitting collectors onto independent cadences is the right
shape.

The weaknesses are concentrated rather than diffuse: a repeated lock-leak
pattern, partition DDL on the hot write path, a god-package in `collector`, a
3,386-line `postgresql.go`, and a linter configuration too permissive to catch
the dead code that has accumulated.

---

## 1. Bugs

### 1.1 [SOLVED] Leaked read lock and Oracle cursor on a query-timeout race

Five call sites checked `ctx.Err() == context.DeadlineExceeded` *before*
checking `err` and before `defer unlock()`. If a query returned successfully in
the same instant its deadline expired, the function returned still holding
`Database.reconnectMU.RLock()`. Every later `reconnect()` then blocked forever
on the write lock, so Dead Connection Detection could never rebuild that
database's pool, and the `*sql.Rows` kept a pooled connection.

Fixed in v0.6.0 HARM by adding `queryRowsContext` in `collector/database.go` and
converting all six call sites in `collector.go` and `performance.go` (the five
broken ones plus `scrapeSQLDetails`, which was already correct, for uniformity).
The helper wraps `ctx.Err()`, so `errors.Is(err, context.DeadlineExceeded)` now
works downstream.

### 1.2 Password file is not trimmed

`DatabaseConfig.GetPassword` in `collector/config.go` returns `string(bytes)`
verbatim, so a file created with `echo secret > pw.txt` carries a trailing
newline into the Oracle password and authentication fails with no useful
diagnostic. Needs `strings.TrimRight(..., "\r\n")`.

### 1.3 Vault secrets are cached for the process lifetime

`fetchHashiCorpVaultSecret` short-circuits whenever `fetchedSecert` is
non-empty. With `mountType: database` (HashiCorp dynamic credentials with a
lease), a `reconnect()` after the lease expires keeps presenting dead
credentials and the database stays quarantined permanently. Needs a TTL, or a
cache bypass on reconnect. The field name is also misspelled, and it is mutated
through a value receiver via the `*VaultConfig` pointer.

### 1.4 Histogram buckets are silently ignored

`Metric.MetricsBuckets` is parsed and lower-cased in `collector/metrics.go` and
then never read. `ScrapeMetricSamples` only ever emits a scalar value. Since
`custom-metrics-example/metric-histogram-example.toml` ships with the project, a
user can configure a histogram, receive no error, and get wrong data. Either
implement bucket emission or reject `metricstype = histogram` at load time.

### 1.5 [SOLVED] RESTART_INTERVAL lost data

The periodic restart called `syscall.Exec` directly from a goroutine: no
`cancelWork()`, no `sink.Close()`. Buffered runtime telemetry and ingest
accounting were dropped, in-flight transactions were severed, and PostgreSQL HA
leadership was never released.

Fixed in v0.6.0 HARM, keeping the feature. `run()` now takes a
`*atomic.Bool`, the timer feeds the shutdown `select`, and the exec happens
in `main()` only after every deferred cleanup step has run — flushing the sink before releasing
leadership. `os.Executable()`'s error is handled instead of discarded, and the
`panic` is gone.

### 1.6 [SOLVED] Unbounded ASH catch-up

`scrapeASHSamples` queried `sample_time > watermark` with no upper bound, and
the watermark only advanced after a successful PostgreSQL write. After a
two-hour sink outage, the next pass pulled two hours of
`GV$ACTIVE_SESSION_HISTORY` into one slice in memory.

Fixed in v0.6.0 HARM by mirroring the HARM solution: the query gained
`and ash.sample_time <= :2`, and `activityScanWindow` has the same shape and
semantics as `diagnosticScanWindow`. `activityMaxScanAdvance` (2m) serves as
both the initial lookback and the per-pass advance limit. The bound forced a
companion change: the watermark now also advances to the window's upper bound,
since a bounded empty window would otherwise stall forever — but only after
`rows.Err()` is checked, so a partial read cannot skip uncollected rows.

### 1.7 [SOLVED] Zero-result scrape error was not matchable

`errors.Is(err, newZeroResultError())` compared against a freshly allocated
`*zeroResultError` with no `Is` method, so it could never match.

**Correction to the original review:** this was reported as causing log spam for
`ignoreZeroResult` metrics. That was wrong. `ScrapeMetricSamples` only
constructs the error when `!m.IgnoreZeroResult`, so the mismatch was dead logic,
not active misbehaviour. Fixed in v0.6.0 HARM with a package-level
`errZeroResult` sentinel that survives wrapping and joining; observable
behaviour is unchanged. Restoring the upstream "always return the error, let the flag control logging"
semantics was deliberately rejected, since it would start counting empty results
toward `totalErrors` and failing scrape statuses.

---

## 2. Concurrency and the PostgreSQL write path

### 2.1 Partition DDL runs inside every write transaction

`ensureWritePartitions` issues `create table if not exists ... partition of ...`
for every table with rows, on every `WriteSamples` call. At a 2s activity
cadence that is roughly 43,000 no-op DDL round trips per day, plus two real
problems at the UTC day boundary:

- `CREATE TABLE IF NOT EXISTS` is **not** atomic against concurrent creation in
  PostgreSQL. The activity collector, scheduled scraper, DCD and HARM all write
  `oracle_scrape_status`; at 00:00 UTC two can race and one receives
  `duplicate key value violates unique constraint "pg_type_typname_nsp_index"`,
  aborting the whole batch. There is no SQLSTATE handling anywhere in the sink.
- Actually creating a partition takes `ACCESS EXCLUSIVE` on the parent until
  commit, briefly serializing all writers.

Suggested: memoize created partitions in `Sink`, pre-create the next day's
partitions from a background ticker outside the write transaction, and treat
`23505` / `42P07` as "already exists" rather than a batch failure.

### 2.2 One transaction per pass is all-or-nothing across unrelated domains

A single bad operational row aborts the SQL samples, session samples, scrape
statuses and runtime telemetry for that pass. For telemetry, partial progress
beats atomicity. Suggested: separate transactions per domain, keeping the HARM
events/checkpoint pair atomic, since that one genuinely needs it.

### 2.3 Channel sizing in `scrapeSamples` is load-bearing

`scrapeSamples` drains `errChan` to completion before draining `sampleCh`, so
correctness depends on `sampleCh` being sized to the exact maximum number of
sends. It is correct today, but any future `sampleCh <-` makes it deadlock
silently. `golang.org/x/sync/errgroup` plus a mutex-guarded slice removes the
reasoning entirely, and `x/sync` is already an indirect dependency.

### 2.4 No panic recovery in any collector goroutine

A nil map entry in `MetricsCache.SetLastScraped` (which dereferences
`c.cache[m]` without a nil check) or any driver panic takes down the whole
process. A `defer recover()` plus a log at the top of each per-database
goroutine is cheap insurance for a monitoring agent.

### 2.5 `doScrape` holds `Scraper.mu` for an entire fleet pass

Harmless today because tickers coalesce, but the mutex is doing double duty as
"serialize scrapes" and "protect metric reload". Separating the two would make
the intent clearer.

---

## 3. Scale and cost

### 3.1 [SOLVED] Session sampling volume

`sessionPerformanceQuery` filtered only on `s.type = 'USER'`, so every connected
user session — active or idle — produced a row on every scheduled scrape.
Measured on a live repository: 187,838 rows per 15 minutes, of which 97.3% were
`INACTIVE`/Idle and only **0.09%** carried a real wait class. That extrapolated
to roughly 18M rows/day and about 7 GB/day.

Fixed in v0.6.0 HARM. The snapshot is now explicitly a *census* —
demographic data answering who is connected, from where, and since when —
gated behind `performance.sessions.interval` using the same pattern as
`shouldCollectOperational`. Waiting sessions were already sampled every 2s by
the activity collector, and per-instance session counts already come from
`instanceOperationalQuery`, so no analytical value is lost. Blocking sessions
were deliberately left at full cadence, since that query is already filtered to
blocked sessions and lock chains need the resolution.

Code default is `1m`; every shipped config (examples, docker-compose,
kubernetes) is set to `2m`, giving roughly an 8x reduction. Still open: whether
to move the compiled default to `2m` so it agrees with the shipped configs.

**Regression this change caused, since fixed.** Every session panel in the
Oracle Current Sessions and Blocking dashboard anchored its rows to the
`collected_at` of the newest `scheduled` scrape and joined session samples on
exact equality. That was only valid while the census ran on every pass. Once it
had its own interval, a pass without a census left those panels empty, and
Current Blocking Impact silently reported a longest blocked wait of zero
because its enrichment join found nothing. Session rows now anchor to the
newest census that exists; blocking rows still follow the scrape tick.

The lesson is worth keeping: decoupling a collector's cadence also breaks any
consumer that assumed two datasets shared a timestamp. Searching the dashboards
for that assumption should be part of such a change, not a bug report later.

**Follow-up, not yet done:** normalize the repeating text. A session-identity
dimension table keyed by `(source_database, inst_id, sid, serial_number,
logon_time)` holding `username / machine / program / module / service_name`,
following the existing `oracle_sql_texts` upsert pattern, would cut whatever
remains by roughly another 60%. It is a schema migration and belongs in its own
change.

### 3.2 Startup is serial and slow

`InitializeDatabases` walks databases one at a time, and `warmupSession` opens
`maxOpenConns` (default 10) connections with a hard `time.Sleep(100ms)` each.
Thirty databases means 30+ seconds before the fleet is ready, and the same cost
is paid on every DCD recovery. Warming two or three connections is enough to
prove the pool works, and the godror gate already enforces the 100ms spacing, so
the explicit sleep is redundant. `warmup`'s `i` parameter is also unused.

### 3.3 Clock skew between scraper and database

Every `CollectedAt` comes from the scraper host, while Oracle-side predicates
(`sysdate - :1/86400`, the initial ASH window) are evaluated against the
database clock. Seeding time windows from `systimestamp` on the target would
remove the class of problem. The ASH fix in 1.6 deliberately kept
scraper-clock semantics for consistency with HARM, so this remains open for
both collectors.

---

## 4. Security

### 4.1 HARM incident attribution is self-asserted

The acknowledge and resolve functions take `p_grafana_user_id` and
`p_grafana_login` as plain parameters, so whoever can execute the function can
claim to be any Grafana user. The `database_session_user default session_user`
column in `harm_incident_history` is the only trustworthy identity. This is a
reasonable design given Grafana's `$__user` macro, but it should be stated
explicitly in the documentation so nobody treats the Grafana login as an audit
record.

### 4.2 `os.Expand` silently blanks undefined variables

A typo'd `${DB_PASS}` expands to empty, producing an authentication error rather
than a configuration error. Warning on empty expansion of a referenced variable
would save support time.

### 4.3 `maskDsn` splits on the first `@`

It returns `"***@" + parts[1]`, so a DSN containing `@` in the password or in an
EZConnect string loses the tail of the masked output. Cosmetic, but this is the
function relied on to keep credentials out of logs. `strings.LastIndex` would be
safer.

### 4.4 Container build reproducibility

The Dockerfile is otherwise good — non-root UID 1000, pinned Go version with
checksum verification, pinned action SHAs in CI. `microdnf update -y` makes
builds non-reproducible; pinning the base image by digest would close that.

### 4.5 No action needed

`.env` in the working tree contains a real-looking password, but it is correctly
gitignored and was never committed. Worth confirming the value is not reused
anywhere real.

---

## 5. Structure and maintainability

- **`postgresql/postgresql.go` is 3,386 lines**, holding schema DDL, 20+ write
  paths, partition management, retention and the ingest/runtime buffers.
  Splitting along seams that already exist — `schema.go`, `partitions.go`,
  `retention.go`, `write_performance.go`, `write_operational.go`,
  `telemetry.go` — costs nothing semantically.
- **`Scraper` is a god object.** It embeds `*MetricsConfiguration` and carries
  nine mutex-guarded maps (the session census fix added one more). Each cluster
  is already a de-facto small type with its own lock; making them real types
  (`planCache`, `sqlConsumerTracker`, `counterStore`, `watermarkStore`,
  `censusGate`) would shrink `types.go`, retire the lazy
  `if m == nil { m = map... }` re-initialization scattered through the package,
  and make each unit testable on its own.
- **Duplication worth collapsing:** `int64Ptr`/`stringPtr` in `performance.go`
  versus `nullableInt64`/`nullableString` in `harm.go` are the same functions;
  `scrapeSystemCounters` and `scrapeCPUAndIOCounters` have identical bodies and
  share the `"system"` counter namespace, so a stat name appearing in both
  queries would silently collide; `writeSessionSamples`,
  `writeBlockingSessionSamples` and `writeSQLSamples` repeat a `CopyFrom` shape
  that the existing `copyRows` helper already abstracts.
- **Dead code:** `Scraper.merge`, `Scraper.GetDBs` (the `alertlog/` package it
  references is an empty directory), the non-context `Database.Query`,
  `Database.getUp` (tests only), and `activate(now time.Time)` ignores its
  parameter.
- **Style:** `cleanName` uses `strings.Replace(..., -1)` instead of
  `ReplaceAll`; `for label, _ := range` in `NewScraper`; several `fmt.Errorf`
  calls have no format arguments and should be `errors.New`.

---

## 6. Tooling and tests

### 6.1 `.golangci.yml` is the highest-leverage open item

It sets `default: none` and enables eight linters, none of which find unused
code, unchecked errors, or the bug patterns above. Enabling `unused`,
`errcheck`, `staticcheck`, `ineffassign`, `nilerr`, `unparam`, `copyloopvar` and
`gosec` would have caught the dead functions, the unused parameters, the style
items, and — via `nilerr` — something close to issue 1.1.

### 6.2 Coverage is uneven

At review time: `collector` 51.5%, `postgresql` 23.3%, `ha` 7.8%, `main` 12.0%,
`azvault` 0%. The thinnest coverage is on the two components where failure is
most expensive — leader election, and the SQL the sink generates. Since then,
`collector/activity_window_test.go` and `collector/session_census_test.go` have
been added.

**Correction.** The original review stated there were no integration tests.
That was wrong. `postgresql/postgresql_test.go` contains four PostgreSQL-backed
tests — `TestHARMIncidentLifecyclePostgreSQL`,
`TestOperationalAnalyticsColumnsPostgreSQL`, `TestRepositoryIngestPostgreSQL`
and `TestSQLCursorMetadataPostgreSQL` — which exercise real schema round trips.

The actual gap is that all four skip unless `HARRY_POSTGRES_TEST_URL` is set,
and `.github/workflows/unit-tests-and-build.yml` runs `make go-test` without a
PostgreSQL service, so none of them has ever run in CI. Adding a `postgres:18`
service to that workflow converts four already-written tests into real
regression protection, and is the cheapest quality win in the project.
Extending that suite to cover `Migrate`, a round-trip `WriteSamples` and a
retention pass would reach the partition and upsert SQL that unit tests
cannot.

### 6.3 Repository hygiene

`AGENTS.md`, `codex_session.txt` and `codex_resume_gateway.sh` were untracked
in the root; the latter two were local scratch and are now gitignored. `bin/`
holds a committed binary and tarball.

---

## Remaining work

Tracked in `../TODO.md`.
