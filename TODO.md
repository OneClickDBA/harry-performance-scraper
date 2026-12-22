# TODO

Single source of truth for outstanding work. One line per item; the reasoning
lives in the assessment it references.

- `doc/initial_assessment.md` — full-project review (2026-12-10)
- `doc/harm_assessment.md` — HARM feature review (2026-12-10)
- `doc/privacy_assessment.md` — data masking and PCI DSS scope

Assessments are dated reports. They are not updated to track progress: a
`[SOLVED]` entry there records how something was fixed. Anything still open
is here, and only here. Closing an item means deleting its line, with the
user-visible part going to the changelog in `harry-performance-scraper-web`.

---

## Next feature: data masking / PCI DSS

The goal is keeping the repository **out of the CDE**, not prettifying output,
so masking belongs in the scraper before `WriteSamples` — never in Grafana.
→ privacy_assessment.md

- [ ] Literal normalization for `sql_fulltext` and plan predicates. Reuse the
      quote-splitting already proven in `harry_format_sql`. → privacy §4.1
- [ ] Pattern redaction (PAN with Luhn, IBAN, email, national ID) for the free
      text that cannot be normalized: `module`, `action`, `client_identifier`,
      HARM `message_text`. Second layer, never the only one. → privacy §4.2
- [ ] Per-field capture switches, so a plan can be stored without predicates.
      The guarantee that does not depend on heuristics. → privacy §4.3
- [ ] HMAC option for `client_identifier`, to keep tenant correlation without
      storing identity. → privacy §4.4
- [ ] Audit that no log path emits unredacted SQL or alert-log text.
      → privacy §5
- [ ] Decide the default: compatible (`off`) with a startup warning, or
      secure-by-default. → privacy §6

**Standing rule:** never add `V$SQL_BIND_CAPTURE` until this ships. Binds are
where real values live. → privacy §2

## Supply chain

- [ ] Add the provenance checks to `.github/macaron/policy.dl` once a release
      has been scanned with build attestations present and they are observed to
      pass: `mcn_provenance_available_1`, `mcn_provenance_derived_commit_1`,
      `mcn_provenance_derived_repo_1`, `mcn_provenance_verified_1`,
      `mcn_find_artifact_pipeline_1`. Asserting them before that would fail
      every daily scan.
- [ ] Decide on `mcn_trusted_builder_level_three_1`. Unclear whether Macaron
      accepts GitHub native attestations or requires
      `slsa-framework/slsa-github-generator`; the first release scan answers it.
- [ ] Consider a provenance expectation file (`provenance_expectation` input)
      once provenance exists, to pin what a valid build looks like rather than
      only that one is present.
- [ ] `mcn_provenance_witness_level_one_1` needs the separate *witness* tool.
      Probably not worth adopting; decide and document.

## Correctness

- [ ] Trim the password file. A trailing newline from `echo secret > pw.txt`
      goes into the Oracle password and auth fails with no useful diagnostic.
      → initial §1.2
- [ ] TTL or reconnect-bypass for the HashiCorp Vault secret cache. With
      dynamic credentials, an expired lease leaves the database quarantined
      forever. Also fix the `fetchedSecert` typo. → initial §1.3
- [ ] Histogram buckets: implement emission, or reject `metricstype =
      histogram` at load. Today a configured histogram silently yields wrong
      data, and an example ships with the project. → initial §1.4
- [ ] Memoize created partitions, pre-create ahead of the UTC boundary, and
      treat `23505`/`42P07` as "already exists". `CREATE TABLE IF NOT EXISTS`
      is not atomic against concurrent creation. → initial §2.1
- [ ] Panic recovery per collector goroutine. `MetricsCache.SetLastScraped`
      dereferences a map entry without a nil check; any driver panic takes the
      process down. → initial §2.4
- [ ] Seed time windows from `systimestamp` instead of the scraper clock.
      → initial §3.3

## Scale and cost

- [ ] Session identity dimension table, to stop repeating
      `username/machine/program/module/service_name` on every census row.
      Roughly another 60% off what the census still writes. → initial §3.1
- [ ] Decide whether the compiled `performance.sessions.interval` default
      moves from `1m` to `2m`, which is what every shipped config sets.
      → initial §3.1
- [ ] Warm 2-3 connections instead of `maxOpenConns`, and drop the redundant
      `time.Sleep(100ms)` — the godror gate already spaces connections. 30
      databases currently need 30+ seconds to become ready, and the same cost
      is paid on every DCD recovery. → initial §3.2
- [ ] Consider `maxConcurrentQueries` for the activity collector. Only really
      matters if several configured "databases" are instances of one RAC, which
      would concentrate the burst on a single Oracle. → initial §3.2

## Security

- [ ] Warn when `os.Expand` blanks a referenced variable, instead of producing
      an auth error from an empty password. → initial §4.2
- [ ] `maskDsn` should split on the last `@`, not the first. It is the function
      relied on to keep credentials out of logs. → initial §4.3
- [ ] Pin the container base image by digest; `microdnf update -y` makes builds
      non-reproducible. → initial §4.4
- [ ] Use `:sqlstring` for `${__user.id}` in the HARM action panel, the one
      interpolation without a formatter. → harm §B.5
- [ ] State in the docs that the two-step confirmation is UX, not a control,
      and that Grafana attribution is self-asserted. → harm §C.5, §4.1

## Maintainability

- [ ] Tighten `.golangci.yml`: `unused`, `errcheck`, `staticcheck`,
      `ineffassign`, `nilerr`, `unparam`, `copyloopvar`, `gosec`. Highest
      leverage item in the project — it finds most of the rest of this section.
      → initial §6.1
- [ ] Split `postgresql.go` (3,400+ lines) along the seams that already exist:
      `schema.go`, `partitions.go`, `retention.go`, `write_*.go`,
      `telemetry.go`. → initial §5
- [ ] Extract the state stores out of `Scraper`: `planCache`,
      `sqlConsumerTracker`, `counterStore`, `watermarkStore`, `censusGate`.
      Nine mutex-guarded maps on one struct. → initial §5
- [ ] Collapse duplication: `int64Ptr`/`stringPtr` vs
      `nullableInt64`/`nullableString`; `scrapeSystemCounters` and
      `scrapeCPUAndIOCounters` (identical bodies sharing a counter namespace,
      so a stat name in both queries would silently collide); the `CopyFrom`
      shape that `copyRows` already abstracts. → initial §5
- [ ] Delete dead code: `Scraper.merge`, `Scraper.GetDBs` (its `alertlog/`
      package is an empty directory), non-context `Database.Query`,
      `Database.getUp`, and the ignored parameter in `activate(now)`.
      → initial §5
- [ ] Separate transactions per domain in the sink, so one bad operational row
      stops discarding unrelated samples. Keep the HARM events/checkpoint pair
      atomic. → initial §2.2
- [ ] Replace the hand-sized channels in `scrapeSamples` with `errgroup` plus a
      guarded slice. Correct today, deadlocks silently on any future send.
      → initial §2.3
- [ ] Split the double duty of `Scraper.mu` (serialize scrapes vs protect
      metric reload). → initial §2.5
- [ ] `bin/` holds a committed binary and tarball. → initial §6.3

## Open design questions

- [ ] Should acknowledging silence anything? Today an acknowledged incident
      keeps paging, so operators will stop acknowledging. Emitting `state` as
      an alert label would let notification policy route it. → harm §C.1
- [ ] Per-ORA severity instead of hardcoded `critical`. `ORA-00600` and
      `ORA-01652` are not the same event. → harm §C.2
- [ ] Reopen path for a mis-clicked resolve. `RESOLVED` is terminal and a
      one-shot `ORA-00600` may never produce another event. → harm §C.3
- [ ] Note/comment field on incident transitions. "Known non-issue on this
      instance" is the most valuable thing an operator could leave behind and
      there is nowhere to put it. → harm §C.4
- [ ] Smoke test for the HARM action flow against the Grafana HTTP API. The
      flow depends on Grafana behaviours that are not contractual across
      versions and that degrade silently. → harm §D
- [ ] Show snapshot age on the "Current" session panels, now that the census
      can be up to `performance.sessions.interval` old. → initial §3.1
