# Data Masking and PCI DSS Scope

Analysis of what application-originated data Harry can persist, and what it
would take to keep a Harry repository outside a Cardholder Data Environment.

Prompted by a question from the Spanish Oracle user group (SPOUG), 2026-12-16:
if a developer hardcodes a card number into a query, does Harry capture it?

Short answer: yes, and in more places than the obvious one. Harry is not
designed to extract business data, but several columns carry free text written
by the monitored application, and a literal in a statement reaches at least two
of them.

Status of the work this implies is tracked in `../TODO.md`, not here.

---

## 1. Why this is a scope problem, not a display problem

PCI DSS requirement 3.3 is about masking PAN when displayed. That framing leads
to masking in Grafana, which is the wrong layer: by then the value is already
in PostgreSQL, in its WAL, in the Patroni replica and in every backup.

The useful goal is different. If Harry *can* store a PAN, the repository is
cardholder data storage, which drags into audit scope:

- the PostgreSQL cluster and its backups,
- the standby and its backups,
- Grafana and everyone with access to it,
- and the retention, key management and secure destruction controls for all of
  the above.

A single hardcoded literal can therefore pull an entire monitoring stack into
the CDE. The objective is that the value is **never written**, which means
masking belongs in the scraper, before `WriteSamples`.

## 2. What Harry does not capture

Verified in the code: Harry does **not** read `V$SQL_BIND_CAPTURE`. In an
application that binds its parameters, the real values never enter the
repository at all. This is the single most important property of the current
design, and it is accidental rather than stated.

It should become an explicit, permanent rule. Capturing binds is the obvious
"wouldn't it be useful to see the values" feature request, and it is precisely
where cardholder data lives.

## 3. Inventory of exposed surfaces

Every column below holds text written by the monitored application.

### 3.1 `oracle_sql_texts.sql_fulltext`

`GV$SQL.SQL_FULLTEXT` verbatim. A statement containing
`where pan = '<literal>'` is stored as written. This is the surface everybody
thinks of.

Oracle also preserves comments here, so a literal inside `/* ... */` survives
as well. Hints `/*+ ... */` are comments that must be kept, so comment
stripping cannot be indiscriminate.

### 3.2 `oracle_sql_plans.access_predicates` / `filter_predicates`

**The blind spot.** Oracle renders literals into plan predicates, so the same
value appears a second time, in a different table, under column names nobody
associates with statement text. Disabling SQL text capture alone does not stop
it.

### 3.3 Session and activity attributes

`oracle_session_samples` and `oracle_database_activity_samples` both carry
`module`, `action`, `program`, `machine` and `client_identifier`. These are
populated by the application through `DBMS_APPLICATION_INFO`, and conventions
vary wildly: order identifiers, customer references and occasionally email
addresses end up there.

`client_identifier` deserves separate attention. In multi-tenant applications
it commonly carries end-user identity, which is personal data even when it is
not cardholder data.

### 3.4 HARM diagnostic text

`oracle_diagnostic_alert_events.message_text` and the `latest_message` copy on
`harm_incidents`. Oracle error text can embed values — a unique constraint
violation naming the offending key, a check constraint failure, excerpts from
trace files. New in v0.6.0, so it has no history to migrate.

## 4. Options

### 4.1 Literal normalization — recommended baseline

Replace every string literal and long numeric literal with a placeholder before
writing: `where pan = '<literal>'` becomes `where pan = ?`. This is what
`pg_stat_statements` does, and what Oracle does under `cursor_sharing=FORCE`.

The property that matters for compliance: it requires no judgement about what
is sensitive, so there is no false negative. A pattern that fails to recognise
a value is a silent compliance failure; normalization has no such failure mode.

It must be applied to plan predicates as well as statement text.

Cost: the literal is lost for diagnosis. In practice, a statement that carries
literals is one that should be using binds, and the literal rarely explains the
plan.

Implementation note: the quote-splitting in `harry_format_sql` already walks a
statement distinguishing fragments inside and outside string literals. The same
traversal applies, replacing "format the outside fragments" with "blank the
inside ones".

### 4.2 Pattern redaction — second layer, never the only one

For free text that cannot be normalized because it has no grammar: `module`,
`action`, `client_identifier`, HARM `message_text`.

Detect and replace PAN (13-19 digits **validated with Luhn**, which removes
almost every false positive), IBAN, email, national identifiers.

As the sole control this is not defensible for PCI: an unmatched pattern is an
undetected leak. Layered on top of normalization it is worth having.

### 4.3 Per-field capture switches — the guarantee that needs no heuristic

Today `performance.sqlPlans.enabled: false` removes statement text *and* plans
together. Finer control is needed: capture a plan without its predicates,
capture sessions without `client_identifier`. For a deployment that will not
accept heuristics, this is the control an auditor can verify.

### 4.4 HMAC for correlatable identifiers

Redacting `client_identifier` destroys its usefulness — knowing *which* tenant
is suffering is the point. An HMAC with a per-deployment salt preserves
grouping without storing identity.

### 4.5 What does not work

Masking in Grafana, encrypting the column, or relying on retention. In all
three the value was written, replicated and backed up first.

## 5. Implementation traps already visible

- **HARM event identity.** `diagnosticEventID` hashes `MessageText`. Redacting
  after the identifier is computed changes it between passes and breaks
  deduplication. Redaction must happen before the event is constructed.
- **Comments versus hints.** Stripping SQL comments must preserve `/*+ ... */`.
- **Logs.** Debug paths log scrape context and error text. Masking the storage
  path and leaving a log line is a complete failure of the control.
  `maskDsn` is the existing precedent for redaction in this codebase.
- **Cost.** Normalization runs only for newly seen statements, already bounded
  by `topN`. Pattern redaction over `module`/`action` runs on every activity
  sample for every database, and needs measuring before it is enabled by
  default.

## 6. Proposed configuration shape

```yaml
privacy:
  sqlText: normalize            # off | normalize | redact
  planPredicates: normalize     # off | normalize | redact | drop
  sessionAttributes: redact     # module, action
  clientIdentifier: hash        # off | hash | redact | drop
  diagnosticMessages: redact    # HARM message text
```

The default is a real decision. Compatible (`off`) with a loud startup warning
preserves existing behaviour; secure-by-default protects the deployments most
likely to need it and least likely to read the documentation. For a product
being deployed into a PCI environment, the second is defensible.
