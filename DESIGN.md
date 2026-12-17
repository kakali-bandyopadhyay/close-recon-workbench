# Design

## Contents

- [Overview](#overview)
- [Versions](#versions)
- [Decisions and trade-offs](#decisions-and-trade-offs)
- [Matching](#matching)
- [Episodes and ageing](#episodes-and-ageing)
- [Sign-off](#sign-off)
- [Messaging](#messaging)
- [Security and observability](#security-and-observability)
- [Ingest and completeness](#ingest-and-completeness)
- [Runs and snapshots](#runs-and-snapshots)
- [Locking and concurrency](#locking-and-concurrency)
- [Close lifecycle wiring](#close-lifecycle-wiring)
- [Outbox](#outbox)
- [Audit chain](#audit-chain)
- [Data quality](#data-quality)

## Overview

The repository has three modules. `crw-core` contains plain Java records and deterministic domain functions, with no Spring dependency. `crw-service` handles HTTP, Kafka, PostgreSQL persistence, scheduling, and reports. `crw-simulator` generates stable synthetic feeds and evaluation truth. Configuration and reference data live under `config/`.

The service boundary keeps matching, break projection, and sign-off rules in the pure domain module. Database locking, ETags, transaction boundaries, audit persistence, and event publication are service concerns.

### Architecture

```mermaid
flowchart TB
  SIM[crw-simulator] --> FEEDS[[5 feed topics]]
  SIM --> CTL[[recon.control.v1<br/>batch manifests]]
  subgraph SVC[crw-service]
    C[Feed consumers<br/>idempotent, manual ack] --> STG[(Immutable staging)]
    C -. invalid .-> DLT[[Dead-letter topics]]
    MC[Manifest consumer] --> MAN[(Batch manifests)]
    STG --> CMP{Complete per fund,<br/>date and recon type?}
    MAN --> CMP
    CMP -- complete or cutoff --> RUN[Recon run<br/>content-hashed id]
    RUN --> DQ[DQ checks] --> M[Matcher and<br/>break episodes]
    M --> RES[(Runs, matches,<br/>breaks, episodes)]
    RES --> SO[Close versions<br/>and sign-off]
    STG -- late data after lock --> EX[Post-close<br/>exception]
    EX -- reopen or carry forward --> SO
    SO --> AUD[(Audit hash chain)]
    SO --> OB[(Outbox)]
    RUN --> OB
    EX --> OB
    OB --> PUB[Ordered publisher] --> EV[[recon.events.v1]]
    RES --> API[REST API and<br/>JSON/CSV reports]
    SO --> API
  end
  FEEDS --> C
  CTL --> MC
```

## Versions

Resolved library versions are from the Maven dependency tree. Container tags are from Compose and the Testcontainers configuration. The dependency tree and Compose file are the source of truth.

| Component | Version or image | Source |
|---|---|---|
| Java | 25 | root `pom.xml` |
| Spring Boot | 4.1.2 | parent `pom.xml` |
| Spring Kafka | 4.1.2 | Maven dependency tree |
| kafka-clients | 4.2.2 | Maven dependency tree |
| Flyway | 12.4.0 | Maven dependency tree |
| springdoc OpenAPI | 3.2.0 | `crw-service/pom.xml` |
| Testcontainers | 2.0.3 | parent and module poms |
| PostgreSQL | `postgres:17.12-alpine3.25` | Compose and test configuration |
| Kafka | `apache/kafka:4.4.0` | Compose and test configuration |

## Decisions and trade-offs

| Decision | Alternative | Why | Cost |
|---|---|---|---|
| At-least-once delivery with idempotent writes | Exactly-once delivery | A process can fail after Kafka accepts a message and before PostgreSQL marks its outbox row published. Ingest deduplicates by source and message ID, and outbox consumers receive an event ID. | A repeated message can be delivered and must be deduplicated. |
| Transactional outbox | Kafka transactions | PostgreSQL state and Kafka publication are not committed in one transaction here. The outbox records state changes with the database transaction and publishes afterward. | A crash after broker acknowledgement can cause a repeat. |
| `JdbcClient` and `JdbcTemplate` | JPA | Persistence uses explicit SQL, known locking order, and append-only writes. Version changes use an optimistic `UPDATE ... WHERE version = :v` check. The service has no JPA entity, repository, or entity manager. | SQL and row mapping are maintained directly. |
| One advisory lock per fund | One lock per fund and date | A late record for one date can be assigned to another date's close. The fund lock serializes those related lifecycle changes. | Dates within a fund run serially, while separate funds can proceed concurrently. |
| Greedy tolerance matching | Global min-cost or Hungarian assignment | It is simple, deterministic and easy to explain to operations. Example from the day-one fixture (tolerance 0.02): internal 1,000.00 and 1,000.03, external 1,000.01 and 999.98. Greedy takes the closest pair, 1,000.00 with 1,000.01, and reports 1,000.03 against 999.98 as an `AMOUNT_DIFF` break. The oracle test asserts this result. | A global assignment would match both pairs (1,000.00 with 999.98, 1,000.03 with 1,000.01), so greedy can report a break that an optimal assignment avoids. |
| Ambiguity becomes a break | Automatically choose one tied match | Equal candidate subsets are not distinguishable from the available fields. The matcher reports the ambiguity for review. | Some records remain unresolved for human review. |
| Episodes are a projection | Store episode history as the primary truth | Recomputing from effective runs makes the episode view reproducible and allows corrections to update the projection. Commentary is stored by break key and date. | Episode rows must be recomputed after relevant run changes. |
| HTTP Basic with in-memory users | OAuth 2.0 | Three local demo roles keep this synthetic service self-contained. | Passwords are plain text in local configuration and this is not production identity management. |

## Matching

`Matcher.passOrder()` returns `NORM`, `P1`, `P2`, `P3`, `P2B`, `P4`.

| Pass | Behavior |
|---|---|
| `NORM` | Normalize external security IDs. Unmapped IDs and duplicate external business rows become breaks. |
| `P1` | Pair exact tuples within a reconciliation-type bucket. |
| `P2` | Greedily pair eligible one-to-one candidates by score, then record IDs for deterministic ties. |
| `P3` | For movement and trade reconciliations, search bounded many-to-one subsets. |
| `P2B` | Classify remaining records as missing or mismatched. For balance reconciliation it may explain a balance difference using related movement breaks. |
| `P4` | Diagnose one-to-one cross-currency pairs as currency mismatches. |

A run covers one fund, and buckets are scoped by account and currency within it. Positions add security ID. Trades add security ID, side, and trade date. Cash movements add movement type. Cash balances use account and currency. Exact tuples add quantity for positions, quantity/price/amount/settlement date for trades, amount/value date/movement type for movements, and closing balance for balances.

Tolerances come from [`config/match-rules.yml`](config/match-rules.yml). A zero tolerance requires equality. Pass three examines at most eight candidates, subset sizes two through four, and at most 154 subsets per target. Multiple equally preferred subsets produce `MANY_TO_ONE_AMBIGUOUS`. More than eight candidates produce `MANY_TO_ONE_UNRESOLVED`. Each pass indexes records by its bucket or difference key, so a record is compared only with records that share the key. Candidate scoring is O(Σ |I_b||E_b|) over buckets, plus sorting. With small buckets the cost grows roughly in line with the number of records; the worst case, all records in one bucket, is still quadratic. Subset enumeration has the stated fixed per-target bound.

The cross-currency diagnostic matches on a currency-free key and applicable non-currency fields. It does not accept a currency mismatch as a match. Break reason codes include `MISSING_INTERNAL`, `MISSING_EXTERNAL`, `QTY_DIFF`, `PRICE_DIFF`, `AMOUNT_DIFF`, `SETTLE_DATE_DIFF`, `VALUE_DATE_DIFF`, `BALANCE_DIFF`, `CCY_MISMATCH`, `SECURITY_ID_UNMAPPED`, `DUPLICATE_EXTERNAL`, `MANY_TO_ONE_UNRESOLVED`, and `MANY_TO_ONE_AMBIGUOUS`.

`signed_diff` is internal minus external. It uses quantity for positions, closing balance for balance reconciliation, amount for movements, and settlement cash for trades. It is blank for `CCY_MISMATCH`, `SECURITY_ID_UNMAPPED`, `DUPLICATE_EXTERNAL`, and both many-to-one break reasons. The matcher is a deterministic pipeline of passes.

Sources include [`Matcher.java`](crw-core/src/main/java/dev/closerecon/core/match/Matcher.java), [`match-rules.yml`](config/match-rules.yml), and the day-one fixture oracle.

## Episodes and ageing

For each fund and reconciliation type, an effective run is the run referenced by the locked close when one exists for the date. Otherwise it is the complete run with the highest `run_seq`. Incomplete runs do not enter the episode projection. A present break extends an open episode. Its first effective absence resolves it. A later reappearance creates the next episode number.

The projection is recomputed from runs, not kept as the authoritative history. Commentary is retained by `(break_key, date)` and attaches when that date falls inside an episode's interval. Open age is measured at the `as_of_date` of the run being reported, using business days. Resolved episodes have no open age. Buckets are `0–1`, `2–5`, `6–10`, `11–30`, and `>30` business days.

Sources are the [`ageing` package](crw-core/src/main/java/dev/closerecon/core/ageing/) and the episode oracle and projection tests.

## Sign-off

Three distinct demo users perform PREPARE, REVIEW, and APPROVE. APPROVE records APPROVED and then LOCKED in one transaction, with an audit event for each transition. The state diagram is [`docs/signoff-state.mmd`](docs/signoff-state.mmd).

```mermaid
stateDiagram-v2
  [*] --> OPEN
  OPEN --> PREPARED: prepare (preparer)
  PREPARED --> REVIEWED: review (reviewer)
  PREPARED --> OPEN: reject (reviewer, comment)
  REVIEWED --> APPROVED: approve (approver)
  REVIEWED --> OPEN: reject (approver, comment)
  APPROVED --> LOCKED: lock (system, same transaction)
  OPEN --> STALE: new effective run
  PREPARED --> STALE: new effective run
  REVIEWED --> STALE: new effective run
  OPEN --> ABANDONED: abandon reopen (approver)
  PREPARED --> ABANDONED: abandon reopen (approver)
  REVIEWED --> ABANDONED: abandon reopen (approver)
  STALE --> [*]
  LOCKED --> [*]
  ABANDONED --> [*]
```

The transition API maps a missing `If-Match` to 400, role refusal to 403, illegal state or a not-effective run to 409, a stale ETag to 412, and input or business guards to 422. The transition service checks version and state before ETag, then the domain checks role, distinct-user, reason, input, freshness, commentary, and preparation guards. Direct API `LOCK` and `MARK_STALE` are system-only and return 403.

A new effective run stales an open, prepared, or reviewed version and creates the next open version. Reopen creates a new version while preserving the prior locked row. A successful reopened close appends a supersession row. Abandoning a reopen leaves the prior locked version current and makes the exception open again. APPROVE rechecks open exceptions. The default materiality threshold is USD 10,000 and commentary is required only when the computed absolute effect is strictly greater than that value, or when another coded commentary condition applies.

The close-version and approval transaction diagrams are [`docs/close-versions.mmd`](docs/close-versions.mmd) and [`docs/approve-transaction.mmd`](docs/approve-transaction.mmd).

```mermaid
flowchart TD
  V1[v1 OPEN on run 1] --> P1[v1 PREPARED, then REVIEWED]
  P1 -- correction batch completes: run 2 --> STALEV1[v1 STALE]
  STALEV1 --> V2[v2 OPEN on run 2]
  V2 -- three distinct users sign --> L2[v2 LOCKED]
  L2 -- late data for the same date --> X[Post-close exception OPEN,<br/>assigned to the earliest unlocked close]
  X -- ACCEPT_NEXT_DAY --> N[Exception RESOLVED,<br/>carried item on the assigned close]
  X -- REOPEN --> V3[v3 OPEN on run 3<br/>exception REOPEN_PENDING]
  V3 -- signed --> L3[v3 LOCKED<br/>exception RESOLVED_BY_REOPEN]
  V3 -- ABANDON_REOPEN --> A3[v3 ABANDONED<br/>exception OPEN again, v2 stays current]
  L3 -. supersession row v2 to v3, v2 row unchanged .-> L2
```

```mermaid
sequenceDiagram
  actor A as Approver
  participant API as Sign-off service
  participant DB as PostgreSQL
  participant PUB as Outbox publisher
  participant K as recon.events.v1
  A->>API: POST transitions APPROVE (versionNo, If-Match)
  API->>DB: Take fund advisory lock
  API->>DB: Lock close row
  API->>API: Version check (409), ETag check (412)
  API->>API: Role, user, state and guard checks (403, 409, 422)
  API->>DB: Version APPROVED then LOCKED, audit rows, outbox rows
  DB-->>API: Commit releases the lock
  API-->>A: 200 with new ETag
  PUB->>DB: Claim unpublished rows in seq order
  PUB->>K: Send and wait for acknowledgement
  PUB->>DB: Mark published
```

## Messaging

The service creates six partitions and one replica for the five feed topics, `recon.control.v1`, `recon.events.v1`, and the six dead-letter topics (one per feed topic and one for `recon.control.v1`; `recon.events.v1` has none). Each feed listener has a topic-specific consumer group. The simulator uses `fund_id|as_of_date` as the Kafka key for feed records and manifests. Corrections are evaluated using their batch sequence, so correctness does not depend on Kafka arrival order.

Invalid messages are routed to the original topic plus `.DLT`. The outbox publisher takes a publisher advisory lock, claims unpublished rows in `seq` order, waits for broker acknowledgement, and then records publication. Its event key is `fundId|reconType|asOfDate`; the event ID is also sent in a Kafka header.

## Security and observability

The demo accounts are `preparer1`, `reviewer1`, and `approver1`. Compose reads their plain-text local passwords from `.env`. CSRF is disabled and HTTP Basic is used. The health, OpenAPI, and Swagger routes are public. Only the Actuator health endpoint is exposed by Actuator.

Database triggers reject mutation of audit and other append-only rows. The migrations create `crw_audit_writer` with select and insert grants on `audit_event`, but the Compose application connects using `DB_USER` (default `close_recon`) and does not `SET ROLE crw_audit_writer`. The append-only triggers still apply to application writes.

Micrometer meters are `crw.ingest.messages`, `crw.ingest.batches`, `crw.runs.created`, `crw.runs.create` (timer), `crw.dq.results`, `crw.breaks.created`, `crw.outbox.pending`, and `crw.outbox.published`.

## Ingest and completeness

Feed values use the schema-version-one snake-case envelope and topic/source/record-type mappings in [`config/expected-sources.yml`](config/expected-sources.yml). Required fields and enum values are validated before staging. Invalid messages go to the source topic's dead-letter topic. Feed and manifest listeners acknowledge only after the transactional ingest call returns. Recoverable database failures are retried three times before dead-letter routing.

`payload_sha256` covers canonical JSON for the payload object alone. Canonical JSON sorts object keys, retains array order, and writes decimal numbers without exponent notation or insignificant trailing zeroes. A repeated `(source_id, message_id)` is a duplicate only when its payload hash and identity fields match. Otherwise a message conflict is recorded. Batch and trigger digests hash sorted message ID and payload hash lines.

A complete trigger is inserted once per digest when every configured source for a fund, date, and type is complete. Orphan correction, sequence-gap, incomplete-manifest, and completeness issues clear when their condition is resolved. Message identity, manifest mismatch, duplicate-base, and correction-conflict issues remain for review.

## Runs and snapshots

Before cutoff, an incomplete trigger is consumed without creating a run. After cutoff, it creates a `BLOCKED_INCOMPLETE` run. A complete set creates a `COMPLETE` run. The run ID is SHA-256 over sorted `msg:<message_id>:<payload_sha256>` lines for the required sources, sorted `manifest:<batch_id>:<record_count>:<content_hash>` lines, then the cross-reference, FX, calendar, expected-sources and match-rules snapshot IDs and the matcher build ID. Including manifests means a late manifest changes the ID. The input digest covers only message lines. Git metadata is stored separately and is not hashed.

Reference snapshot IDs hash the kind and canonical JSON. CSV input rows are sorted by their keys before canonicalization. The matcher build ID hashes sorted relative paths and source-file hashes for `crw-core/src/main` and its pom. `run_seq` orders runs by insertion after the fund lock is acquired and drives effective-run selection, because `created_at` is the transaction start time and can misorder overlapping transactions.

## Locking and concurrency

Every transaction that writes ingest, run, episode, close, exception, audit, or outbox rows takes one PostgreSQL advisory transaction lock scoped to the fund: `pg_advisory_xact_lock(hashtextextended('fund:' || fundId, 0))`. It is acquired before any decision reads. Close lifecycle work locks in this order: fund advisory lock, close row, close-version rows, post-close exception rows, then audit and outbox inserts. Run processing claims one trigger and commits before selecting another.

The fund lock serializes dates for the same fund, including matching and episode projection. Different funds can proceed in parallel. This avoids cross-date races involving late exceptions, shared audit chains, episode rebuilding, and run ordering. One fund is therefore processed serially by the current service design.

### Deadlock analysis

An intermittent PostgreSQL deadlock in CI had two causes. First, the run consumer and the cutoff check each held several fund/date advisory locks in one transaction and took them in different orders, which can form a lock cycle. Each transaction now takes exactly one advisory lock, and the consumer commits after every trigger. Second, scheduled jobs fired at context startup and overlapped the integration tests' multi-table cleanup. Scheduling is now a separate configuration (`crw.scheduling.enabled`, default true) that the test profile disables. Test cleanup runs as one transaction with one multi-table truncate. The fix removes both causes rather than adding retries.

## Close lifecycle wiring

`RunService` creates a run, writes DQ results, invokes the matcher with the run's active set and immutable snapshots, persists matches and breaks, then projects episodes. Matching also runs for incomplete runs so results remain visible, while the episode projection excludes them. Complete runs create the first open close version or update an existing non-terminal close. A locked close consumes a trigger without creating another run. Late records create post-close exceptions. Exposure calculations use the run's FX snapshot.

`CloseTransitionService` restores the domain close from version and supersession rows, applies guards under the fund lock, and persists changes with optimistic version checks. Audit and outbox records share the transaction with the state change. `ACCEPT_NEXT_DAY` resolves an exception and writes an append-only carried item against its assigned close date. Carried items stay outside matching and episode projection because the later run does not contain the original date's records.

Before APPROVE or LOCK, an unconsumed complete trigger causes a 409 `RUN_NOT_EFFECTIVE` refusal. This prevents approval during the interval between batch completion and run creation.

## Outbox

Each run, close transition or supersession, exception raise or disposition, and reassignment writes an outbox row in the same transaction as its state change. Rows for one event key are written under that fund's lock, so their sequence order is commit order, including several transitions written in one transaction. One publisher at a time claims rows with `FOR UPDATE SKIP LOCKED` and sends them to `recon.events.v1`. On a failure it stops the batch and records the attempt and error on that row, so later events for the same key are not sent first. If Kafka acknowledges a record and the process fails before PostgreSQL commits `published_at`, the record can be sent again. Delivery is at-least-once, and consumers use the event ID for deduplication.

## Audit chain

Audit events hash canonical JSON containing close ID, version, from and to states, actor, role, event time, and comment. Time is truncated to PostgreSQL microsecond precision before hashing and storage. Each hash includes the previous hash, with an empty value at the first event. A unique index prevents two rows from extending the same close-chain tip. The audit verification endpoint checks both prior links and recomputed hashes.

## Data quality

DQ checks are pure functions in `crw-core/dq`. A zero finding produces no result row. Persisted results identify fund, type, date, origin, severity, count, up to ten sample IDs, and details.

| Check | Severity | Types | Rule |
|---|---|---|---|
| `STATEMENT_ROLLFORWARD_BREAK` | Blocking | R2A, R2B | Per source/account/currency, opening plus movements must equal closing within 0.01. |
| `OPENING_NE_PRIOR_CLOSING` | Warning | R2A | Opening balance differs from the prior business day's closing balance for the same source/account/currency when prior-day data exists. |
| `DUPLICATE_RECORD` | Warning | All | Identical business fields occur under different message IDs for the same source. |
| `STALE_PRICE` | Warning | R1 | Price equals the prior business day's price for the same source/security when prior-day data exists. |
| `CASH_POSITION_INCONSISTENT` | Warning | R2B | Trade settlement cash and cash movement settlement entries differ by more than 0.01 by account/currency. |
| `ISIN_CHECK_DIGIT` | Warning | R1, R3 | An internal security ID fails its ISIN check digit. |
| `NON_POSITIVE_PRICE` | Warning | R1, R3 | Price is zero or negative. |
