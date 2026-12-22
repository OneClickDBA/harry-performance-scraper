# HARM Assessment

Focused review of HARM (Harry Alert Resolution Manager) — the Oracle
`ORA-XXXXX` diagnostic incident feature — carried out on 2026-12-10 while the
work was still on a feature branch. Everything marked **[SOLVED]** below
shipped squash merged into `main` as release **v0.6.0 HARM**, which is the
reference to use: the branch commits are not reachable from `main`. This is a
companion to `initial_assessment.md`, which covers the rest of the scraper.

Scope: `collector/harm.go`, the HARM schema and write path in
`postgresql/postgresql.go`, both provisioned Grafana dashboards, the HARM
alert rule, the compose/provisioning wiring, and
`site/docs/configuration/harm.md` in the documentation repository. Nothing was
executed; the development environment was not started.

**Status lives in `../TODO.md`, not here.** This is a dated report: a `[SOLVED]`
entry records how something was fixed, and open findings are tracked as a
single list in `../TODO.md`. This file changes only to correct a factual error.

Lineage note: the interaction technique originates in _Super Harry Quest_
(`../super-harry-quest/`), a Grafana tech demo that renders a game from
PostgreSQL. That demo is explicitly read-only and keeps state in the dashboard
URL. HARM reuses the same "URL is the state machine" idea but adds writes,
which is where the interesting questions live.

---

## Verdict

**It is not really a hack.** It is a constrained remote-procedure call issued
through a reporting tool, and it is better defended than the description
suggests. The two properties that matter are both present:

- The function, not the dashboard, enforces the transition. `p_confirmation`
  is checked inside `harm_acknowledge_incident` / `harm_resolve_incident`, so
  the panel's `where ${command:sqlstring} = 'ACKNOWLEDGE'` is an optimization,
  not the safety barrier. Even if PostgreSQL chose to evaluate the
  set-returning function before filtering, no write would occur.
- The state machine is monotonic and idempotent. `OPEN → ACKNOWLEDGED →
  RESOLVED` is terminal, re-running a transition returns `ALREADY_*` and
  appends no history, and `select ... for update` serializes concurrent
  operators. That is what makes replaying a bookmarked or shared action URL
  harmless, which is the single biggest risk in driving writes from a GET-like
  surface.

The documentation is also unusually honest. The `:::danger Trusted operators
only` block already discloses the self-asserted Grafana identity, the fact
that function execution is not confined to the supplied dashboard, and the
absence of per-user database authorization. The RAC limitation —
`V$DIAG_ALERT_EXT` is instance-local, not a `GV$` view, so a load-balanced
service does not guarantee full alert-log coverage — is disclosed plainly.
Several findings I would normally raise are therefore already accepted
trade-offs rather than oversights.

What follows is what is *not* covered by those disclosures.

---

## A. Must fix before v0.6.0 — all three resolved

### A.1 [SOLVED] Shipped Compose stack contradicted the permission model

`site/docs/configuration/harm.md` correctly prescribes a separate `grafana`
role with `GRANT SELECT` on three tables and `GRANT EXECUTE` on the two
functions. The reference deployment does none of that:

- `docker-compose/grafana/datasources/datasources.yaml` connects Grafana as
  `${POSTGRES_USER}`.
- `docker-compose/scraper/config.yaml` uses the same `${POSTGRES_USER}` for
  the scraper.
- `docker-compose/compose.yaml` sets that to `harry_monitoring`, which in the
  `postgres:18` image is the database owner and a **superuser**.

Consequences in the reference deployment:

- Grafana is the function's definer, so `SECURITY DEFINER` grants nothing and
  `revoke all on function ... from public` is decorative.
- Grafana does not need the functions at all. It can
  `UPDATE harm_incidents SET state = 'RESOLVED'`, delete evidence, or drop
  partitions directly from a panel.
- Every careful property of the function design — the confirmation token, the
  row lock, the append-only history — is advisory for anyone who can author or
  edit a panel against that datasource.

This matters more than a normal docs/sample mismatch, because operators copy
Compose files into production far more often than they copy a SQL snippet out
of a documentation page.

**Fixed.** `docker-compose/postgres/10-harry-grafana-role.sh` now provisions a
dedicated login role at initdb time with `CONNECT`, `USAGE`, `SELECT` on the
repository and `EXECUTE` on functions, granted through `ALTER DEFAULT
PRIVILEGES` so that every table and partition Harry creates later is covered.
The Grafana datasource connects as `GRAFANA_DB_USER` and the script refuses to
run if that matches `POSTGRES_USER`, so the misconfiguration cannot silently
return. `SECURITY DEFINER` now does real work, and there is somewhere to stand
for a future read-only HARM viewer role.

Follow-up defect, found in testing and since fixed: making Grafana a
non-owner turned the schema's `revoke all on function ... from public` from
decorative into effective, and nothing granted `EXECUTE` back. The datasource
could read incidents and not acknowledge them. Harry now owns that grant
through `output.postgresql.grafanaRole` and reapplies it on every migration,
naming the two action functions by signature; a configured role that does not
exist fails startup instead of producing half-working dashboards.

Residual: on a new database the function grant uses `ALTER DEFAULT PRIVILEGES
... ON FUNCTIONS`, because the HARM functions do not exist when initdb runs, so
any future function in that schema would also be granted. On an existing
database the script grants the two functions by name, which is the narrow form.

Operational note learned the hard way: PostgreSQL entrypoint scripts run only
on an empty data directory, so the first version of this fix broke every
already-running deployment the moment the datasource was repointed. The script
is now idempotent and documented as a one-time manual migration step for live
repositories.

### A.2 [SOLVED] An operator resolving mid-pass failed the whole batch

In `recordDiagnosticOccurrence`, the final fallback is:

```go
err = tx.QueryRow(ctx, update, ...).Scan(&incidentID)
if err != nil {
    return 0, fmt.Errorf("update active HARM incident for %s/%s: %w", ...)
}
```

The sequence `insert ... on conflict do nothing returning` → `ErrNoRows` →
`update ... where state in ('OPEN','ACKNOWLEDGED')` has a window. If an
operator resolves that incident between the two statements, the `UPDATE`
matches nothing, `Scan` returns `pgx.ErrNoRows`, and that is treated as a hard
error. The whole HARM transaction for that database rolls back: the events are
not persisted and the checkpoint does not advance.

It self-healed on the next cycle, but logged a misleading error and lost a
pass. The window is narrow but widest exactly when an operator is working an
incident storm.

**Fixed.** The body moved to `attachDiagnosticOccurrence`, which returns the
`errDiagnosticIncidentRaced` sentinel on `ErrNoRows`, and
`recordDiagnosticOccurrence` retries it up to three times. `ErrNoRows` from
`QueryRow` is a client-side condition, not a server error, so the surrounding
transaction is not aborted and the retry is valid inside it. The second
attempt sees the committed `RESOLVED` state and either attaches the event as
delayed evidence or opens a new incident, depending on whether it predates the
resolution.

### A.3 [SOLVED] `problem_key` was excluded from incident identity

The grouping key is:

```sql
create unique index ... on harm_incidents
  (source_database, inst_id, coalesce(con_id, -1), ora_code)
  where state in ('OPEN', 'ACKNOWLEDGED');
```

`problem_key` is stored on both the event and the incident, and ignored for
identity. For `ORA-00600` and `ORA-07445` — the two error classes where HARM
is most valuable — the problem key (for example `ORA 600 [kdsgrp1]`) is
precisely what distinguishes one Oracle bug from an unrelated one. Today two
genuinely different `ORA-00600` failures on the same instance merge into a
single incident, acquire one combined `occurrence_count`, and are resolved by
one click.

The documentation described the grouping as a feature ("instead of opening
hundreds of incidents"), which is right for `ORA-01652`-style repetition and
wrong for `ORA-006xx`.

**Fixed.** `coalesce(problem_key, '')` joins the identity in the unique partial
index, the `ON CONFLICT` target, the delayed-evidence lookup and the
active-incident update, where `problem_key` is now matched rather than
overwritten. Error numbers that carry no problem key group exactly as before.
Because `create index if not exists` would have kept the old definition under
the old name, the superseded index is dropped by name during migration and the
replacement is created as `harm_incidents_unresolved_identity_idx`.

---

## B. Should fix

### B.1 [SOLVED] The HARM write path was the only one without batching

`writeDiagnosticEvents` issues, per event: one `INSERT ... ON CONFLICT DO
NOTHING`, then one to three statements inside `recordDiagnosticOccurrence`,
then one `UPDATE` to link the event to its incident. Everywhere else in the
sink uses `CopyFrom` or `pgx.Batch`.

This compounds with the window arithmetic. With `interval: 2m` and
`overlap: 5m`, each pass deliberately re-reads roughly 2.5 passes' worth of
events, and every duplicate still costs a round trip to discover that
`RowsAffected() == 0`. During a genuine alert-log storm — a deadlock cascade,
or a disk-full `ORA-01652` loop writing thousands of entries — this becomes
thousands of serialized round trips inside one transaction, holding it open
while the rest of the sink wants the pool (`maxConns: 4` by default).

**Fixed.** `insertDiagnosticEvents` sends every insert in one `pgx.Batch` and
returns only the rows that actually inserted, so a pass whose window is all
duplicates now costs one round trip instead of one per event. Incident links
are batched the same way in `writeDiagnosticIncidentLinks`. The incident
resolution itself stays sequential because each step needs the identifier the
previous one returned, but it only runs for genuinely new evidence.

Still available if a storm ever outgrows this: caching identity to incident
within a batch and applying `occurrence_count` increments in aggregate, which
would collapse a thousand repeats of one fault into a single update.

### B.2 [SOLVED] HARM was the only collector with no runtime telemetry

`collectDiagnosticAlerts` builds a `SampleBatch` with events, checkpoints and
scrape statuses, but never sets `Runtime`. Scheduled scrapes, activity
sampling and DCD all emit a `RuntimeSample` with scheduling lag, missed
intervals, databases attempted and succeeded.

So HARM was invisible on the runtime dashboards, and `run()` was called
synchronously from a ticker, so a fleet-wide pass longer than `harm.interval`
silently degraded into running continuously with no missed-interval signal.

**Fixed.** `runHARMCycle` emits a `RuntimeSample` per cycle using DCD's shape:
scheduling lag, duration, missed intervals, databases attempted and succeeded,
events stored and errors. A database that is quarantined or still starting is
counted as neither an attempt nor an error. The cycle is also rescheduled from
completion rather than on a fixed ticker, matching DCD. The Harry PostgreSQL
Repository Health dashboard gained a HARM Diagnostic Collection section
between Dead Connection Detection and Latest Collector State.

### B.3 [SOLVED] Incidents outlive the evidence they point to

`partitionedTables()` includes `oracle_diagnostic_alert_events`, so raw
evidence is dropped on the normal daily retention schedule. Neither
`harm_incidents` nor `harm_incident_history` appears in `partitionedTables()`
or in any `deleteExpired*` routine.

The documentation states the survival of incident state as intentional, and
that is defensible. The undocumented consequence is not: a resolved incident
from beyond the retention horizon still renders in the dashboard, and its
"Immutable Diagnostic Evidence" panel is simply empty, because the partition
holding its events was dropped. An operator reviewing incident history cannot
distinguish "no evidence was ever recorded" from "the evidence expired".

Two things are needed: an explicit statement in the docs that evidence expires
while incidents do not, and some operator-facing path to prune or archive
resolved incidents — even just a documented `DELETE` recipe.

**Correction to this finding.** "Unbounded growth with no story" overstated it.
An incident that outlives its evidence keeps its ORA code, problem key, fault
signature, first and last seen timestamps, occurrence count, `latest_message`
and full lifecycle history — it loses the individual events, not its meaning.
At roughly 250 bytes a row, growth was never the practical problem. The real
defect was that an operator could not distinguish expired evidence from
evidence that never existed.

**Fixed**, in three parts. The Immutable Diagnostic Evidence panel now emits a
summary row built from the incident's own counters when no raw event survives,
so the empty table is gone. Optional `harm.resolvedRetention` deletes resolved
incidents, defaulting to zero because an incident is audit evidence; deletion
additionally requires that no `harm_incident_events` row still references the
incident, which both guarantees no dangling references and makes eligibility
follow partition retention automatically. The documentation now states the two
horizons and carries a manual prune recipe for deployments under audit-log
retention rules.

### B.4 [SOLVED] ORA code extraction was narrower than it looked

Both the filter and the extraction use `ORA-[[:digit:]]{5}`:

- Exactly five digits. The short forms `ORA-600` and `ORA-7445`, which do
  appear in alert-log message bodies, are not matched — and because the same
  pattern is in the `WHERE`, such a message is not collected at all.
- `regexp_substr` returns the first match. A cascade whose text begins
  `ORA-00603 ... ORA-00600 ...` is keyed on `ORA-00603`, so the incident is
  filed under the symptom rather than the cause.
- A six-digit sequence would be truncated to its first five digits.

None of these are catastrophic, but the error classes they affect are the ones
HARM exists for.

**Fixed.** The pattern is now `ORA-[[:digit:]]{1,5}([^[:digit:]]|$)` in both
the filter and the extraction, and the code is stored exactly as Oracle wrote
it rather than normalised, so `ORA-600` and `ORA-00600` remain distinct
incidents. The trailing boundary stops a six-digit sequence being truncated to
its first five.

A companion change addresses the case the pattern exposed: when ADR leaves
`PROBLEM_KEY` null, `diagnosticFaultSignature` derives a discriminator from the
first non-empty bracketed argument, stored in a new `fault_signature` column
and joined to the active incident identity. `ORA-600 fuck you` and
`ORA-600 fuck you [sigsev] [stack]` are now separate incidents while a storm of
one fault still groups. Only the first argument is used, because later ones
carry addresses and program counters that vary per occurrence.

First-match extraction is also resolved. `diagnosticFaults` splits a message
into every distinct fault it reports and pairs each code with the arguments
that follow it, so a cascade opens one incident per error and an inner
argument list is never credited to the wrapper around it. Evidence links to
incidents many-to-many through the new partitioned `harm_incident_events`
table; `oracle_diagnostic_alert_events.incident_id` still names the primary
incident, so no historical data needed migrating. Oracle now only filters,
while Go owns what counts as an ORA code, which removes the duplicated pattern
that caused this class of bug.

### B.5 `${__user.id}` is the one interpolation without a formatter

Panel 4 of the action dashboard uses `${command:sqlstring}`,
`${incident_id:sqlstring}` and `${__user.login:sqlstring}` — and then
`nullif('${__user.id}', '')::bigint`, interpolated raw inside quotes. Grafana
always supplies a numeric user id, so this is latent rather than live, and the
`nullif` handling of anonymous sessions is thoughtful. It should still use
`:sqlstring` for consistency, so no future reader concludes that raw
interpolation is the house style.

---

## C. Design questions, not defects

These are deliberate, documented choices. I am flagging them because v0.6.0 is
the release that sets expectations for the feature.

### C.1 Acknowledgement does not silence anything

The alert rule selects `state in ('OPEN', 'ACKNOWLEDGED')`, and the docs state
plainly that an acknowledged incident "remains unresolved and alerting". In
every other incident tool, acknowledge means "a human owns this, stop paging".
Here it only records who looked.

The predictable outcome is that operators stop acknowledging, because it costs
two clicks and changes nothing they can feel. Keeping the incident visible is
right; keeping it *paging* is the part worth reconsidering. Emitting `state`
as an alert label would let a notification policy route `ACKNOWLEDGED`
differently without changing the rule's semantics.

### C.2 Severity is hardcoded `critical` for every ORA code

The rule sets `severity: critical` unconditionally. `ORA-00600` and
`ORA-01652` are not the same kind of event, and a single severity guarantees
either alert fatigue or an under-alerted critical. A mapping from ORA code
class to severity — even a small static table that the rule joins — would make
the alert actionable.

### C.3 `RESOLVED` is terminal with no undo

A mis-click on the confirmation link closes an incident permanently. A new
incident only appears if the condition produces another event after the
resolution timestamp, which for a one-shot `ORA-00600` may never happen. The
history preserves the mistake, but there is no operator path back. Most
incident managers allow reopen; at minimum this deserves a documented DBA
recovery `UPDATE`.

### C.4 There is nowhere to record *why*

`harm_incident_history` captures who, when, and the state transition, but has
no note or comment column. For a feature whose stated purpose is human
resolution of diagnostic incidents, "resolved because this is a known
non-issue on this instance" is the most valuable thing an operator could
leave behind, and there is nowhere to put it.

### C.5 The two-step confirmation is UX, not a control

`VIEW → CONFIRM_ACKNOWLEDGE → ACKNOWLEDGE` is three URL states, and anyone can
navigate directly to the third. The docs imply this; it is worth saying
outright, so nobody presents the two-step flow as a safety property in a demo.

---

## D. Grafana coupling risk

The action flow depends on a fairly deep stack of Grafana behaviours: textbox
variables with `hide: 2`, data links that rewrite `var-*` parameters,
`${__data.fields[...]}` in link URLs, the `:sqlstring` and `:raw` formatters,
the `${__user.id}` / `${__user.login}` built-ins, and `${__url_time_range}`.
None of these are contractual across Grafana versions, and a change in any of
them degrades silently — the dashboard still renders, the link still exists,
and the action simply stops working or stops attributing correctly.

The Compose stack pins Grafana by image digest, which protects the demo but
not users who run their own Grafana. There is also no smoke test that walks
`VIEW → CONFIRM → ACKNOWLEDGE` and asserts the resulting state, so a silent
break would most likely be discovered by an operator who believes they
acknowledged an incident and did not.

A lightweight guard: a scripted check against the Grafana HTTP API that
renders the action panel queries for a seeded incident and asserts the
outcomes, run against the Compose stack in the release process.

---

## E. Tests

Better than I credited in `initial_assessment.md`, which claimed there was no
integration coverage. That was wrong and is corrected here:
`TestHARMIncidentLifecyclePostgreSQL` is a real end-to-end test over the
schema — it exercises duplicate suppression across overlapping collection,
`CONFIRMATION_REQUIRED`, the acknowledge and resolve transitions, and history
rows. Three more PostgreSQL-backed tests exist for operational analytics,
repository ingest and SQL cursor metadata.

The gap is that all four skip unless `HARRY_POSTGRES_TEST_URL` is set, and
`.github/workflows/unit-tests-and-build.yml` runs `make go-test` with no
PostgreSQL service. **They have therefore never run in CI.** Adding a
`postgres:18` service to that workflow and setting the variable would turn
four already-written tests into real regression protection, which is the
cheapest quality win available in the whole project.

Not covered by any test: the dashboard SQL itself, the alert rule query, and
the resolve-during-collection race in A.2.

---

## F. Remaining work

Tracked in `../TODO.md`.
