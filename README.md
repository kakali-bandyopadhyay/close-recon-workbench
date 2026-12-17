# Close Recon Workbench

The workbench reconciles synthetic internal, custodian, and prime-broker feeds for positions, cash, and trades. It ages breaks and runs a three-person close sign-off with immutable versions and an audit chain. All sample data is synthetic.

## Architecture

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

## What's built

| Area | What it does | Where |
|---|---|---|
| Ingest and completeness | Validates feeds and manifests, records immutable staging, and evaluates completeness and cutoff | [service ingest](crw-service/src/main/java/dev/closerecon/service/ingest/) |
| Data quality | Reports blocking and warning checks for ingested and reconciled records | [core DQ](crw-core/src/main/java/dev/closerecon/core/dq/) |
| Matcher | Normalizes identifiers and matches positions, balances, movements, and trades | [core matcher](crw-core/src/main/java/dev/closerecon/core/match/) |
| Episodes and ageing | Projects recurring breaks and reports business-day age | [core ageing](crw-core/src/main/java/dev/closerecon/core/ageing/) |
| Close versions and sign-off | Applies role, separation-of-duties, freshness, and commentary guards | [core sign-off](crw-core/src/main/java/dev/closerecon/core/signoff/) |
| Late data and reopen | Tracks post-close exceptions, carry-forward, reopen, and supersession | [service sign-off](crw-service/src/main/java/dev/closerecon/service/signoff/) |
| Audit chain | Appends and verifies hash-linked transition records | [service audit](crw-service/src/main/java/dev/closerecon/service/signoff/) |
| Outbox | Publishes committed state changes in sequence to Kafka | [service outbox](crw-service/src/main/java/dev/closerecon/service/outbox/) |
| REST and reports | Serves close, run, break, audit, OpenAPI, JSON, and CSV routes | [service API](crw-service/src/main/java/dev/closerecon/service/api/) |
| Simulator and evaluation | Generates deterministic feeds and labelled evaluation rows | [simulator](crw-simulator/src/main/java/dev/closerecon/simulator/) |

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

## Verification

Run `./mvnw -B verify` from Bash or `mvnw.cmd -B verify` from PowerShell. Docker is required for Testcontainers. The last full run passed 217 tests with none skipped: core 153, simulator 8, service 56 ([details](FINDINGS.md#results)).

## Key results

All figures are BUILD results on synthetic data.

- **Matcher:** 29/29 day-one oracle rows; across three simulator seeds (12,921 labelled rows each), recall, precision and reason-code accuracy of 1.000000 with 0 field mismatches, as expected by construction ([results](FINDINGS.md#results)).
- **Sign-off and episodes:** 104/104 transition-table rows and 18/18 episode rows ([evidence](FINDINGS.md#definition-of-done-evidence)).
- **Concurrency:** the tests for cross-date races fail when the fund lock is switched off and pass with it on ([what testing changed](FINDINGS.md#what-testing-changed)).

## Documentation

- [Design and implementation decisions](DESIGN.md)
- [Results, evidence, and limits](FINDINGS.md)
- [Architecture diagram](docs/architecture.mmd), [close versions diagram](docs/close-versions.mmd), [approval sequence](docs/approve-transaction.mmd), [sign-off states](docs/signoff-state.mmd)
- [Synthetic fixture guide](fixtures/README.md)

## Authorship

The matcher, break episodes and ageing, and the close-version and sign-off domain (`crw-core` packages `match`, `ageing`, `signoff`) were designed and written by me, with oracle tests from my own Excel fixtures. The service, persistence, messaging and simulator were designed by me and built with an AI coding agent from written specs, with each step reviewed against a definition of done.

## Data and limits

The data is synthetic. It contains no real fund, firm, or custodian information. This is not a production system. The limits and untested areas are listed in [FINDINGS.md](FINDINGS.md#limits).

## License

MIT. See [LICENSE](LICENSE).
