# Design

## Ingest

Feed values use the schema-version-1 snake_case envelope and topic/source/record-type mappings in `config/expected-sources.yml`. Required staging fields and enum values are checked before storage; malformed or invalid values go to the source topic's `.DLT` topic. The five feed listeners and the `recon.control.v1` manifest listener use the `crw-ingest` group, manual immediate acknowledgement, and acknowledge only after the transactional ingest service returns. Transient and recoverable database failures retry three times before dead-letter routing.

`payload_sha256` is the SHA-256 of canonical JSON for the payload object alone; a missing or null payload is `{}`. Canonical JSON sorts object keys, retains array order, and writes decimal numbers without exponent notation or insignificant trailing zeroes. A repeated `(source_id, message_id)` is a duplicate only when the payload hash and identity fields (`record_type`, `fund_id`, `as_of_date`, `batch_id`, `action`, `corrects`) match. Otherwise it is recorded as a message conflict. Batch and trigger input digests hash sorted `<message_id>:<payload_sha256>\n` lines.

The `ingest_message` primary key `(source_id, message_id)` is the cross-staging-table idempotency key. Ingest transactions take a PostgreSQL advisory transaction lock over `fund_id|as_of_date` before evaluating batches, corrections, completeness, and triggers. A `COMPLETE` trigger is inserted once per digest when every required source for a reconciliation type is complete. `ORPHAN_CORRECTION`, sequence-gap, incomplete-manifest, and completeness issues clear when their defining condition is resolved; message identity, manifest mismatch, duplicate-base, and correction-conflict issues remain for review.

Testcontainers are Spring `@ServiceConnection` beans in one imported test configuration so Spring shuts down listeners and producers before the containers. The test-only `org.springframework.boot:spring-boot-testcontainers` dependency enables those service connections; the producer physical close timeout is capped at two seconds. S1 adds `V2__ingest_state.sql`; the later v0.7.x Phase 1b migration also called V2 in its plan and must take the next free migration number when that work begins.

## Runs and snapshots

At consumption, run status uses current source state: every required source COMPLETE yields COMPLETE; otherwise a run is created as BLOCKED_INCOMPLETE only after the configured cutoff, and before cutoff the trigger is consumed without creating a run. The run ID is SHA-256 over sorted `msg:<message_id>:<payload_sha256>\n` lines for required sources, sorted `manifest:<batch_id>:<record_count>:<content_hash>\n` lines, then the `xref:`, `fx:`, `calendar:`, `expected_sources:`, `match_rules:`, and `matcher:` snapshot/build lines. Including manifests ensures a late manifest changes the ID. `input_digest` hashes only the message lines, matching the S1 trigger digest; git commit metadata is stored separately and is not hashed.

Reference snapshot IDs hash the kind, a newline, and canonical JSON. CSV input rows are sorted by their keys before canonicalization. The matcher build ID hashes sorted `<relative-path>:<file-sha256>\n` lines for every file under `crw-core/src/main` and `crw-core/pom.xml`; file hashes use the source bytes as stored. Git metadata falls back to `none` if Git cannot be read and adds `-dirty` when the working tree has changes.

## Locking and concurrency

Each transaction takes at most one `fund|D` advisory transaction lock. The global order for close lifecycle work is `pg_advisory_xact_lock(fund|D)` → close row `FOR UPDATE` → `close_version` rows → `post_close_exception` rows → inserts into append-only `audit_event` and `outbox`. Ingest and cutoff evaluation take the advisory lock before updating any rows for that fund and date. Run consumption first reads an unlocked trigger candidate, takes its fund/date advisory lock, then claims that trigger row `FOR UPDATE`; it processes one trigger and commits before selecting another. Thus consumers never accumulate advisory locks across dates.

No transaction may take a second `fund|D` lock. A reopen that must lock both its origin date D and a later request date D+k takes those advisory locks in ascending date order, before touching close or exception rows.

The initial code confirmed two deadlock paths. `RunService.consumePending()` had `@Transactional` on a loop that repeatedly took a fund/date advisory lock, while `IngestStateService.evaluateCutoffs()` had one transaction around nested fund/date loops that did the same; those opposite iteration orders can form a PostgreSQL advisory-lock cycle. Separately, `@EnableScheduling` lived on `IngestConfiguration`, so the one-hour fixed delays did not prevent the first scheduled executions at context startup. The run consumer and cutoff poll could therefore overlap the integration tests' multi-table cleanup. Scheduling is now enabled by a conditional configuration (`crw.scheduling.enabled`, default true) and disabled by the test profile. Cleanup uses one transaction, `SET LOCAL session_replication_role = replica`, and one multi-table truncate so append-only guards remain active in ordinary test operations.

## Close lifecycle wiring

The S7 run-to-match, episode projection, close-version persistence, and late-data exception wiring is not implemented yet. The current `RunService` creates runs and DQ rows only; it does not persist K1 matches/breaks or call the K2 domain.

## Outbox

V4 adds an event partition key, attempt count, and last error to the outbox schema and orders unpublished rows by `(created_at,id)`. The transactional event writers and Kafka publisher are not implemented yet; delivery guarantees and publisher lock behavior remain to be documented with that implementation.

## Audit chain

V4 adds a unique, NULLS-NOT-DISTINCT constraint on `(close_id,prev_hash)` so only one audit event can extend a chain tip, including its initial null tip. Canonical event hashing, event writers, and the verification endpoint are not implemented yet.

## K1 matching

`Matcher` owns the deterministic K1 pipeline and its focused pass functions. `passOrder()` exposes the ordered pass labels for inspection; these labels are not Strategy objects. Cross-type rule decisions use `MatchContext`, and break records retain their currency so R2a explanation checks stay scoped to fund, account, and currency.

## Data quality

DQ checks are pure functions in `crw-core/dq`. A zero finding produces no result row. Persisted results identify fund, reconciliation type, date, origin (`INGEST` or `RUN`), severity, count, up to ten sample IDs, and details.

| Check | Severity | Types | Rule |
|---|---|---|---|
| STATEMENT_ROLLFORWARD_BREAK | BLOCKING | R2a, R2b | Per source/account/currency, opening plus the day's movements must equal closing within 0.01. |
| OPENING_NE_PRIOR_CLOSING | WARNING | R2a | Opening balance differs from the prior business day's closing balance for the same source/account/currency, when prior-day data exists. |
| DUPLICATE_RECORD | WARNING | All | Identical business fields occur under different message IDs for the same source. |
| STALE_PRICE | WARNING | R1 | Price equals the previous business day's price for the same source/security, when prior-day data exists. |
| CASH_POSITION_INCONSISTENT | WARNING | R2b | Trade settlement cash for date D differs from cash movement settlement entries for D by more than 0.01, grouped by account/currency. |
| ISIN_CHECK_DIGIT | WARNING | R1, R3 | An internal security ID fails its ISIN check digit. |
| NON_POSITIVE_PRICE | WARNING | R1, R3 | Price is zero or negative. |
