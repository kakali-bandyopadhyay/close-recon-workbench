# Findings

## Build log

S4 (BUILD, synthetic): K1 Day-1 oracle 29/29 rows match; 4 property tests (seed 20261219).
S5b (BUILD, synthetic): T6 evaluation of the K1 matcher against independent simulator ground truth - seeds 42, 7, 1234; 12,921 labelled rows per seed; recall, precision and reason-code accuracy 1.000000 for every reason code; MATCH exact 12,078/12,078; 0 field mismatches; K1 unchanged. Simulator fixes: EP4 settle dates 2 business days apart, catalogue dates shifted by business day (holiday-crossing pairs C11/C17 keep crossing), item 20 reverse many-to-one, holiday calendar from config/holidays.yml.
S6 (BUILD, synthetic): K1.6 episode oracle 18/18 rows (4 snapshots); 3 episode property tests (seed 20261222); K2 transition table 104/104 rows; version, guard, exception and 5 scenario tests.
