# Close Recon Workbench

The workbench reconciles synthetic internal, custodian, and prime-broker feeds for positions, cash, and trades. It also reconciles the internal trade-date book (IBOR) with the fund-accounting book (ABOR) for tax lots and position valuation. It ages breaks and runs a three-person close sign-off with immutable versions and an audit chain. All sample data is synthetic.

## Architecture

```mermaid
flowchart TB
  SIM[crw-simulator] --> FEEDS[[7 feed topics]]
  SIM --> CTL[[recon.control.v1<br/>batch manifests]]
  subgraph SVC[crw-service]
    C[Feed consumers<br/>idempotent, manual ack] --> STG[(Immutable staging)]
    C -. invalid .-> DLT[[Dead-letter topics]]
    MC[Manifest consumer] --> MAN[(Batch manifests)]
    STG --> CMP{Complete per fund,<br/>date and recon type?}
    MAN --> CMP
    CMP -- complete or cutoff --> RUN[Recon run<br/>content-hashed id]
    RUN --> DQ[DQ checks] --> M[Matcher, tax lots, valuation<br/>and break episodes]
    M --> RES[(Runs, matches,<br/>breaks, episodes,<br/>valuation bridges)]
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

## What's built

| Area | What it does | Where |
|---|---|---|
| Ingest and completeness | Validates feeds and manifests, records immutable staging, and evaluates completeness and cutoff | [service ingest](crw-service/src/main/java/dev/closerecon/service/ingest/) |
| Data quality | Reports blocking and warning checks for ingested and reconciled records, including lot and valuation inputs | [core DQ](crw-core/src/main/java/dev/closerecon/core/dq/) |
| Matcher | Normalizes identifiers and matches positions, balances, movements, trades, and tax lots | [core matcher](crw-core/src/main/java/dev/closerecon/core/match/) |
| Tax lots (R5) | Matches open lots, including splits; recognizes when the two books relieved a sale with different methods; compares book cost | [core lots](crw-core/src/main/java/dev/closerecon/core/lots/) |
| Position valuation (R4) | Creates one break per component (quantity or timing, price, FX, accrued interest) and a market-value bridge that adds up exactly | [core valuation](crw-core/src/main/java/dev/closerecon/core/valuation/) |
| Episodes and ageing | Projects recurring breaks and reports business-day age | [core ageing](crw-core/src/main/java/dev/closerecon/core/ageing/) |
| Close versions and sign-off | Applies role, separation-of-duties, freshness, and commentary guards | [core sign-off](crw-core/src/main/java/dev/closerecon/core/signoff/) |
| Late data and reopen | Tracks post-close exceptions, carry-forward, reopen, and supersession | [service sign-off](crw-service/src/main/java/dev/closerecon/service/signoff/) |
| Audit chain | Appends and verifies hash-linked transition records | [service audit](crw-service/src/main/java/dev/closerecon/service/signoff/) |
| Outbox | Publishes committed state changes in sequence to Kafka | [service outbox](crw-service/src/main/java/dev/closerecon/service/outbox/) |
| REST and reports | Serves close, run, break, audit, OpenAPI, JSON, and CSV routes, including the summary by reconciliation type | [service API](crw-service/src/main/java/dev/closerecon/service/api/) |
| Simulator and evaluation | Generates deterministic standard and two-book feeds and labelled evaluation rows | [simulator](crw-simulator/src/main/java/dev/closerecon/simulator/) |

The diagram shows the two reconciliations between the internal book and the accounting book. Neither reads the other's results. Their breaks go through the same episodes, ageing, and sign-off as all others ([design](DESIGN.md#two-book-reconciliation)).

```mermaid
flowchart TB
  IL[Internal book<br/>open tax lots] --> R5{{R5 tax lots}}
  AL[Accounting book<br/>open tax lots, book cost] --> R5
  TR[Trades of the day] -- sales --> R5
  TR -- after the accounting<br/>cutoff --> R4{{R4 position<br/>and valuation}}
  IP[Internal book<br/>positions, prices, FX, accruals] --> R4
  AP[Accounting book<br/>positions, prices, FX, accruals] --> R4
  R5 --> B5[Lot breaks<br/>Relief-method mismatch<br/>Book-cost difference]
  R4 --> B4[One break per component:<br/>quantity or timing, price,<br/>FX, accrual, invalid input]
  R4 --> VB[(Market-value bridge<br/>per position)]
  B5 --> EP[Episodes, age, owner team,<br/>commentary and sign-off]
  B4 --> EP
```

## Quickstart

Create `.env` once, set its local database and three demo passwords, then run these commands from the repository root. The `.env` file is ignored by Git. The demo users are `preparer1`, `reviewer1`, and `approver1`; their passwords are read from `.env`.

PowerShell

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
docker compose up -d --build
while ($true) { try { $health = Invoke-RestMethod http://localhost:8090/actuator/health; if ($health.status -eq 'UP') { break } } catch {}; Start-Sleep -Seconds 2 }
docker compose --profile simulator run --build --rm simulator
$password = (Select-String '^CRW_PREPARER_PASSWORD=' .env).Line.Split('=', 2)[1]
$headers = @{ Authorization = 'Basic ' + [Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes("preparer1:$password")) }
$closeUri = 'http://localhost:8090/api/v1/closes?fundId=EQUITY_LS&asOfDate=2026-12-23&reconType=R1'
while ($true) { $closes = Invoke-RestMethod -Headers $headers $closeUri; if ($closes.Count -gt 0) { break }; Start-Sleep -Seconds 2 }
$closes
Invoke-WebRequest -Headers ($headers + @{ Accept = 'text/csv' }) -Uri 'http://localhost:8090/api/v1/reports/break-ageing?fundId=EQUITY_LS&asOfDate=2026-12-23&reconType=R1' -OutFile "$env:TEMP\crw-break-ageing.csv"
Import-Csv "$env:TEMP\crw-break-ageing.csv" | Select-Object -First 1
```

Bash

```bash
if [ ! -f .env ]; then cp .env.example .env; fi
set -a; source .env; set +a
docker compose up -d --build
until [ "$(curl -fsS http://localhost:8090/actuator/health | grep -o '"status":"UP"')" = '"status":"UP"' ]; do sleep 2; done
docker compose --profile simulator run --build --rm simulator
while ! curl -fsS -u "preparer1:$CRW_PREPARER_PASSWORD" 'http://localhost:8090/api/v1/closes?fundId=EQUITY_LS&asOfDate=2026-12-23&reconType=R1' | grep -q '"id"'; do sleep 2; done
curl -fsS -u "preparer1:$CRW_PREPARER_PASSWORD" 'http://localhost:8090/api/v1/closes?fundId=EQUITY_LS&asOfDate=2026-12-23&reconType=R1'
curl -fsS -u "preparer1:$CRW_PREPARER_PASSWORD" -H 'Accept: text/csv' 'http://localhost:8090/api/v1/reports/break-ageing?fundId=EQUITY_LS&asOfDate=2026-12-23&reconType=R1' -o /tmp/crw-break-ageing.csv
head -n 2 /tmp/crw-break-ageing.csv
```

The example uses one seed-42 fund, date, and reconciliation type. Open [Swagger UI](http://localhost:8090/swagger-ui/index.html) after the service is healthy. Simulator dates are fixed at 23, 24, 28, and 29 December 2026. The container uses the real clock, so cutoff behavior depends on the run date. The end-to-end test uses a controlled clock.

### Two-book scenario

PowerShell (run in the same window as the first block):

```powershell
docker compose --profile simulator down
docker compose up -d --build
while ($true) { try { $health = Invoke-RestMethod http://localhost:8090/actuator/health; if ($health.status -eq 'UP') { break } } catch {}; Start-Sleep -Seconds 2 }
docker compose --profile simulator run --build --rm simulator --scenario books --bootstrap kafka:9092 --phase BASE
foreach ($type in 'R4','R5') { while ($true) { $closes = Invoke-RestMethod -Headers $headers "http://localhost:8090/api/v1/closes?fundId=EQUITY_LS&asOfDate=2026-12-24&reconType=$type"; if ($closes.Count -gt 0) { break }; Start-Sleep -Seconds 2 } }
Invoke-WebRequest -Headers ($headers + @{ Accept = 'text/csv' }) -Uri 'http://localhost:8090/api/v1/reports/ibor-abor-summary?fund=EQUITY_LS&asOf=2026-12-24' -OutFile "$env:TEMP\crw-book-summary.csv"
Import-Csv "$env:TEMP\crw-book-summary.csv" | Format-Table
```

Bash:

```bash
docker compose --profile simulator down
docker compose up -d --build
until [ "$(curl -fsS http://localhost:8090/actuator/health | grep -o '"status":"UP"')" = '"status":"UP"' ]; do sleep 2; done
docker compose --profile simulator run --build --rm simulator --scenario books --bootstrap kafka:9092 --phase BASE
for type in R4 R5; do until curl -fsS -u "preparer1:$CRW_PREPARER_PASSWORD" "http://localhost:8090/api/v1/closes?fundId=EQUITY_LS&asOfDate=2026-12-24&reconType=$type" | grep -q '"id"'; do sleep 2; done; done
curl -fsS -u "preparer1:$CRW_PREPARER_PASSWORD" -H 'Accept: text/csv' 'http://localhost:8090/api/v1/reports/ibor-abor-summary?fund=EQUITY_LS&asOf=2026-12-24' -o /tmp/crw-book-summary.csv
cat /tmp/crw-book-summary.csv
```

Each scenario feeds only its own reconciliations (standard: R1, R2A, R2B, R3; books: R4, R5). With the real clock, the others can appear as `BLOCKED_INCOMPLETE` once a date's cutoff has passed. The books scenario needs an empty database because both scenarios send position and trade batches for the same funds and dates.

## Verification

Run `./mvnw -B verify` from Bash or `mvnw.cmd -B verify` from PowerShell. Docker is required for Testcontainers. The last full run passed 361 tests with none skipped: core 262, simulator 14, service 85 ([details](FINDINGS.md#results)).

## Key results

All figures are BUILD results on synthetic data.

- **Matcher:** 29/29 day-one oracle rows; across three simulator seeds (12,921 labelled rows each), recall, precision and reason-code accuracy of 1.000000 with 0 field mismatches, as expected by construction ([results](FINDINGS.md#results)).
- **Two-book evaluation:** three seeds equal the labelled truth across 2,422 / 2,562 / 2,511 labelled rows, with no differences, as expected by construction ([results](FINDINGS.md#results)).
- **Late correction:** an accounting correction reopens and re-locks both affected closes in the end-to-end test ([evidence](FINDINGS.md#definition-of-done-evidence)).
- **Sign-off and episodes:** 104/104 transition-table rows and 18/18 episode rows ([evidence](FINDINGS.md#definition-of-done-evidence)).
- **Concurrency:** the tests for cross-date races fail when the fund lock is switched off and pass with it on ([what testing changed](FINDINGS.md#what-testing-changed)).

## Documentation

- [Design and implementation decisions](DESIGN.md)
- [Results, evidence, and limits](FINDINGS.md)
- [Architecture diagram](docs/architecture.mmd), [two-book flow](docs/two-book-flow.mmd), [relief-method check](docs/relief-method-check.mmd), [timing breaks](docs/timing-breaks.mmd), [close versions diagram](docs/close-versions.mmd), [approval sequence](docs/approve-transaction.mmd), [sign-off states](docs/signoff-state.mmd)
- [Synthetic fixture guide](fixtures/README.md)

## Authorship

The matcher, lot relief, tax-lot and valuation reconciliation, break episodes and ageing, and the close-version and sign-off domain (`crw-core` packages `match`, `lots`, `valuation`, `ageing`, `signoff`) were designed and written by me, with oracle tests from my own Excel fixtures. The service, persistence, messaging, data-quality checks and simulator were designed by me and built with an AI coding agent from written specs, with each step reviewed against a definition of done.

## Data and limits

The data is synthetic. It contains no real fund, firm, or custodian information. This is not a production system. The limits and untested areas are listed in [FINDINGS.md](FINDINGS.md#limits).

## License

MIT. See [LICENSE](LICENSE).
