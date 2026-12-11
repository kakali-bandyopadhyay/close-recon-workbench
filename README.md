# Close Recon Workbench

A personal build of a synthetic, multi-source close reconciliation workbench. It contains no real fund, firm, custodian, or portfolio data and is not a production system.

## Run locally

Copy `.env.example` to `.env` and set local-only passwords, then run `docker compose up --build`. The service listens at `http://localhost:8090`; health is public at `/actuator/health` and the API docs at `/swagger-ui/index.html`. PostgreSQL is published on 5442 and Kafka on 19092.

Run verification with `./mvnw -B verify` (Windows: `mvnw.cmd -B verify`). The optional simulator container is enabled with `docker compose --profile simulator up --build`.

This is a personal build using synthetic data only.
