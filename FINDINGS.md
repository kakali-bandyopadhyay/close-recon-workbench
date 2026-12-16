# Findings

## Build log

S4 (BUILD, synthetic): K1 Day-1 oracle 29/29 rows match; 4 property tests (seed 20261219).
S5b (BUILD, synthetic): T6 evaluation of the K1 matcher against independent simulator ground truth - seeds 42, 7, 1234; 12,921 labelled rows per seed; recall, precision and reason-code accuracy 1.000000 for every reason code; MATCH exact 12,078/12,078; 0 field mismatches; K1 unchanged. Simulator fixes: EP4 settle dates 2 business days apart, catalogue dates shifted by business day (holiday-crossing pairs C11/C17 keep crossing), item 20 reverse many-to-one, holiday calendar from config/holidays.yml.
S6 (BUILD, synthetic): K1.6 episode oracle 18/18 rows (4 snapshots); 3 episode property tests (seed 20261222); K2 transition table 104/104 rows; version, guard, exception and 5 scenario tests.
S7 (BUILD, synthetic): close lifecycle wiring, sign-off API, audit hash chain, ordered outbox, late data and reopen; verify 153 core / 8 simulator / 55 service tests, 0 failed, 0 skipped. Concurrency tests C1-C11. Finding: a lock per fund and date did not protect rows of other dates (a close could lock with an open late-data exception); replaced by one lock per fund. With that lock switched off, C8, C9 and C10 fail (open exception on a locked close; duplicate audit-chain link; duplicate break episode). Finding: open exceptions were checked only at PREPARE; APPROVE now refuses them too. Run order uses run_seq instead of created_at.
