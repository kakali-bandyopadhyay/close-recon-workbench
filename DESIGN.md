# Design

## Ingest

Feed values use the schema-version-1 snake_case envelope and topic/source/record-type mappings in `config/expected-sources.yml`. Required staging fields
and enum values are checked before storage; malformed or invalid values go to the source topic's `.DLT` topic. The five feed listeners and the `recon.control.v1`
manifest listener use the `crw-ingest` group, manual immediate acknowledgement, and acknowledge only after the transactional ingest service returns. Transient
and recoverable database failures retry three times before dead-letter routing.

`payload_sha256` is the SHA-256 of canonical JSON for the payload object alone; a missing or null payload is `{}`. Canonical JSON sorts object keys, retains
array order, and writes decimal numbers without exponent notation or insignificant trailing zeroes. A repeated `(source_id, message_id)` is a duplicate
only when the payload hash and identity fields (`record_type`, `fund_id`, `as_of_date`, `batch_id`, `action`, `corrects`) match. Otherwise it is recorded
as a message conflict. Batch and trigger input digests hash sorted `<message_id>:<payload_sha256>\n` lines.

The `ingest_message` primary key `(source_id, message_id)` is the cross-staging-table idempotency key. Ingest transactions take the fund-scoped PostgreSQL
advisory transaction lock before evaluating batches, corrections, completeness, and triggers. A `COMPLETE` trigger is inserted once per digest when every
required source for a reconciliation type is complete. `ORPHAN_CORRECTION`, sequence-gap, incomplete-manifest, and completeness issues clear when their
defining condition is resolved; message identity, manifest mismatch, duplicate-base, and correction-conflict issues remain for review.

Testcontainers are Spring `@ServiceConnection` beans in one imported test configuration so Spring shuts down listeners and producers before the containers.
The test-only `org.springframework.boot:spring-boot-testcontainers` dependency enables those service connections; the producer physical close timeout is
capped at two seconds. S1 adds `V2__ingest_state.sql`; the later v0.7.x Phase 1b migration also called V2 in its plan and must take the next free migration
number when that work begins.

## Runs and snapshots

At consumption, run status uses current source state: every required source COMPLETE yields COMPLETE; otherwise a run is created as BLOCKED_INCOMPLETE
only after the configured cutoff, and before cutoff the trigger is consumed without creating a run. The run ID is SHA-256 over sorted `msg:<message_id>:<payload_sha256>\n`
lines for required sources, sorted `manifest:<batch_id>:<record_count>:<content_hash>\n` lines, then the `xref:`, `fx:`, `calendar:`, `expected_sources:`,
`match_rules:`, and `matcher:` snapshot/build lines. Including manifests ensures a late manifest changes the ID. `input_digest` hashes only the message
lines, matching the S1 trigger digest; git commit metadata is stored separately and is not hashed.

Reference snapshot IDs hash the kind, a newline, and canonical JSON. CSV input rows are sorted by their keys before canonicalization. The matcher build
ID hashes sorted `<relative-path>:<file-sha256>\n` lines for every file under `crw-core/src/main` and `crw-core/pom.xml`; file hashes use the source bytes
as stored. Git metadata falls back to `none` if Git cannot be read and adds `-dirty` when the working tree has changes.

`recon_run.run_seq` orders runs by insertion after the fund lock is acquired. Episode projection and latest-complete-run guards use this sequence instead
of transaction-start `created_at` timestamps.

## Locking and concurrency

Every transaction that writes ingest, run, episode, close, exception, audit, or outbox rows takes one PostgreSQL advisory transaction lock scoped to the
fund using `pg_advisory_xact_lock(hashtextextended('fund:' || fundId, 0))`. It is acquired before any decision reads. The global order for close lifecycle
work is the fund advisory lock → close row `FOR UPDATE` → `close_version` rows → `post_close_exception` rows → append-only `audit_event` and `outbox` inserts.
Exception disposition reads only the fund id before locking, then loads the exception and closes. `RunService.consumePending()` reads a candidate fund,
acquires its lock, then claims the trigger row `FOR UPDATE`; it processes one trigger and commits before selecting another.

The fund lock serializes dates of the same fund, including matching and episode projection. Different funds continue in parallel. This prevents cross-date
races where a late exception can be assigned to a close being locked, two late records can append to one audit chain concurrently, episode rebuilds can
collide, or transaction-start timestamps can misorder runs. Serializing one fund is acceptable because the supported workload benefits more from consistent
close lifecycle state than concurrent processing of its dates, while separate funds remain independent.

The initial code confirmed two deadlock paths. `RunService.consumePending()` had `@Transactional` on a loop that repeatedly took a fund/date advisory lock,
while `IngestStateService.evaluateCutoffs()` had one transaction around nested fund/date loops that did the same; those opposite iteration orders can form
a PostgreSQL advisory-lock cycle. Separately, `@EnableScheduling` lived on `IngestConfiguration`, so the one-hour fixed delays did not prevent the first
scheduled executions at context startup. The run consumer and cutoff poll could therefore overlap the integration tests' multi-table cleanup. Scheduling
is now enabled by a conditional configuration (`crw.scheduling.enabled`, default true) and disabled by the test profile. Cleanup uses one transaction,
`SET LOCAL session_replication_role = replica`, and one multi-table truncate so append-only guards remain active in ordinary test operations.

## Close lifecycle wiring

`RunService` creates a run, writes its DQ results, invokes K1 using the active set and the immutable reference snapshots recorded on that run, then persists
matches and breaks before projecting episodes. Matching also runs for `BLOCKED_INCOMPLETE` runs so their results remain visible; `EpisodeProjector` receives
the run status and excludes those runs from episode history. COMPLETE runs create the first OPEN close version or call K2 `Close.onNewRun` for an existing
non-terminal close. A locked close consumes its trigger without creating another run; late feed records create a post-close exception instead. The R1–R3
exposure helper is in `crw-service` and uses the run's FX snapshot, never the mutable reference table.

`CloseTransitionService` rehydrates K2 from the persisted version and supersession rows, applies K2 guards under the fund advisory lock, and persists changed
versions with optimistic version checks. The service refuses APPROVE while an open exception is assigned to the close. Audit and outbox records are written
in the same transaction. A reopened close keeps its prior LOCKED version
unchanged; its new version is linked by a supersession row only when the reopened version locks. Exception assignment creates a versionless close row on
demand. `ACCEPT_NEXT_DAY` resolves the exception and writes one append-only carried item against the assigned date; carried items stay outside K1 and episode
projection because K1's D+k run does not contain D's records.

Before APPROVE or LOCK, if pending inputs are clear but an unconsumed COMPLETE trigger exists for D, the service refuses with 409 RUN_NOT_EFFECTIVE. This
closes the interval between batch completion and creation of the corresponding run.

## Outbox

Each run, close transition/supersession, exception raise/disposition, and reassignment writes an outbox row in the same database transaction as its state
change. Writers set `event_key` to `fundId|reconType|asOfDate`. The scheduled publisher takes a dedicated transaction advisory lock, claims unpublished
rows by `seq` with `FOR UPDATE SKIP LOCKED`, sends each row to `recon.events.v1`, waits for the broker acknowledgement, then marks it published. Rows for
one event_key are written under that fund's lock, so their sequence order is commit order and preserves transitions written together in one transaction.
On a failure it stops the batch and increments that row's attempts and last error in a new transaction. A process can fail after Kafka accepts a record
but before PostgreSQL commits `published_at`; delivery is therefore at-least-once, and consumers deduplicate by `event_id`. Kafka transactions would not
make the PostgreSQL state change and Kafka publish atomic without a distributed transaction coordinator, so the transactional outbox is used instead.

## Audit chain

Audit events use canonical JSON containing close id, version number, from/to states, actor, role, occurred-at time, and comment. The timestamp is truncated
to PostgreSQL's microsecond precision before both hashing and storage. The hash is SHA-256 of the prior hash (empty string at the first event) followed
by canonical JSON. V4's unique NULLS-NOT-DISTINCT index on `(close_id,prev_hash)` prevents two writes from extending the same tip. `/api/v1/closes/{id}/audit/verify`
checks both each prior-hash link and each recomputed hash and returns the event count and first broken id.

## K1 matching

`Matcher` owns the deterministic K1 pipeline and its focused pass functions. `passOrder()` exposes the ordered pass labels for inspection; these labels
are not Strategy objects. Cross-type rule decisions use `MatchContext`, and break records retain their currency so R2a explanation checks stay scoped to
fund, account, and currency.

## Data quality

DQ checks are pure functions in `crw-core/dq`. A zero finding produces no result row. Persisted results identify fund, reconciliation type, date, origin
(`INGEST` or `RUN`), severity, count, up to ten sample IDs, and details.

| Check | Severity | Types | Rule |
|---|---|---|---|
| STATEMENT_ROLLFORWARD_BREAK | BLOCKING | R2a, R2b | Per source/account/currency, opening plus the day's movements must equal closing within 0.01. |
| OPENING_NE_PRIOR_CLOSING | WARNING | R2a | Opening balance differs from the prior business day's closing balance for the same source/account/currency, when prior-day data exists. |
| DUPLICATE_RECORD | WARNING | All | Identical business fields occur under different message IDs for the same source. |
| STALE_PRICE | WARNING | R1 | Price equals the previous business day's price for the same source/security, when prior-day data exists. |
| CASH_POSITION_INCONSISTENT | WARNING | R2b | Trade settlement cash for date D differs from cash movement settlement entries for D by more than 0.01, grouped by account/currency. |
| ISIN_CHECK_DIGIT | WARNING | R1, R3 | An internal security ID fails its ISIN check digit. |
| NON_POSITIVE_PRICE | WARNING | R1, R3 | Price is zero or negative. |
