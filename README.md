# UPI Payment Switch Simulator

A Node.js payment-orchestration project that demonstrates a UPI-style debit/credit saga with PostgreSQL, Kafka, a transactional outbox, retries, and compensation. It includes a local PSP request sender and a simulated bank so the full workflow can be run and tested without paid services.

> **Safety and scope:** This is an educational/local simulation, not an actual UPI service. It does not connect to NPCI, PSPs, or real banks, and must not be used to move real money or handle real credentials. It is not certified or production-authorized. The simulator uses synthetic account identifiers and never sends an MPIN.

## What it demonstrates

- **Payment saga:** debit the payer, credit the payee, and refund the payer if credit cannot succeed.
- **Transactional outbox:** persist transaction changes and messages together, then relay messages to Kafka.
- **Reliable processing:** explicit Kafka offset commits after successful handling, retries for transient errors, and a dead-letter topic for malformed messages.
- **Outbox recovery:** leased claims prevent concurrent workers from owning the same row; delivery is at-least-once, so downstream adapters must deduplicate instructions.
- **Bank-response idempotency:** duplicate bank responses do not repeat transaction side effects.
- **Manual intervention:** if both credit and refund fail, the transaction is marked `MANUAL_INTERVENTION_REQUIRED`.
- **Local bank simulator:** configurable outcomes exercise success, declines, retries, refunds, and failure handling.

## Requirements (no paid services)

- Node.js `>=20.13.0`
- Docker Desktop with Docker Compose
- Git, if you plan to publish the project to GitHub

The application, PostgreSQL, Kafka, tests, and CI can all run locally or on GitHub Actions. No cloud account, paid database, or paid Kafka service is required.

## Quick start on Windows (PowerShell)

From the project directory:

```powershell
Copy-Item .env.example .env
npm ci
docker compose up -d --wait postgres kafka
npm run db:migrate
npm test
npm run test:integration
npm run test:e2e
```

The integration and end-to-end commands need PostgreSQL and Kafka running. `npm test` runs the unit suite and skips service-dependent integration cases.

## Visual portfolio demo

Start the local PostgreSQL and Kafka dependencies, then run the full showcase:

```powershell
docker compose up -d --wait postgres kafka
npm run demo:visual
```

Open the printed `http://127.0.0.1:3000` address in your browser. The local dashboard lets you submit a synthetic payment, watch recent transaction states update, and inspect amounts, retry counts, bank references, and failure notes. It polls the database; it is not an event-by-event audit trail. The showcase runner starts the core, simulated bank, and dashboard together. Press `Ctrl+C` to stop those processes, then use `docker compose down` to stop the infrastructure while preserving its database volume.

To run only the dashboard, start `npm start` and `npm run demo:bank` in separate PowerShell windows, then run `npm run dashboard` in another. The dashboard binds to `127.0.0.1` and does not expose Kafka or PostgreSQL to the browser.

The simulated bank succeeds by default. You can set a failure mode before `npm run demo:visual` to make every payment in that showcase run exercise the selected path:

```powershell
$env:DEMO_BANK_FAIL_DEBIT = 'true'
npm run demo:visual
```

Other useful modes are `$env:DEMO_BANK_FAIL_CREDIT_COUNT = '1'` for one failed credit followed by success, `4` for credit retries followed by a refund, or `4` together with `$env:DEMO_BANK_FAIL_REFUND = 'true'` to show manual intervention. These are simulator settings, not payment choices sent to a real bank. After stopping the showcase, clear any settings you used:

```powershell
Remove-Item Env:DEMO_BANK_FAIL_DEBIT -ErrorAction SilentlyContinue
Remove-Item Env:DEMO_BANK_FAIL_CREDIT_COUNT -ErrorAction SilentlyContinue
Remove-Item Env:DEMO_BANK_FAIL_REFUND -ErrorAction SilentlyContinue
```

Run one happy-path payment demo:

```powershell
npm run demo
```

Run the core as a host process instead:

```powershell
npm start
```

The startup script applies pending database migrations before starting the workers. Use `Ctrl+C` to stop the host process.

### Optional: run the core in Docker

Do not run the containerized core at the same time as the host core or demo; both would consume from the same Kafka topics.

```powershell
docker compose --profile app up -d --build
docker compose logs -f core-service
```

Stop the containerized app with `docker compose --profile app stop core-service`. The optional app profile uses the Compose PostgreSQL and Kafka services.

## Useful commands

| Command | Purpose |
| --- | --- |
| `npm ci` | Install the exact locked dependency versions |
| `npm run db:migrate` | Apply pending PostgreSQL migrations |
| `npm test` | Run unit tests; skip service-dependent integration tests |
| `npm run test:integration` | Test Kafka delivery and PostgreSQL outbox/idempotency behavior |
| `npm run test:e2e` | Run five complete simulated payment scenarios |
| `npm run demo` | Run one successful local payment |
| `npm run demo:bank` | Start the simulated bank adapter |
| `npm run demo:send` | Submit a demo payment request |
| `npm run demo:visual` | Start the core, simulated bank, and local visual dashboard |
| `npm run dashboard` | Start only the local dashboard/API |
| `npm start` | Migrate and start the host-based core service |
| `npm run dev` | Start the core with Node's file watcher |

The end-to-end scenarios cover success, a credit retry that succeeds, debit decline, credit failure followed by a successful refund, and failed refund requiring manual intervention.

## Architecture

```text
PSP simulator
     | payment.request.v1
     v
Core service ---- PostgreSQL transaction + outbox
     |                         ^
     | bank.instruction.v1     | relay/reconciliation workers
     v                         |
Bank simulator ---- bank.response.v1
     |
     +---- payment.response.v1 ----> PSP simulator
```

The core consumes payment requests and bank responses and publishes bank instructions, final payment responses, and malformed bank responses to the dead-letter topic.

| Topic | Purpose |
| --- | --- |
| `payment.request.v1` | Incoming simulated PSP payment requests |
| `bank.instruction.v1` | Debit, credit, and refund instructions |
| `bank.response.v1` | Simulated bank outcomes |
| `payment.response.v1` | Final transaction outcomes |
| `bank.response.failed` | Dead-letter messages that could not be processed |

## Configuration

`.env.example` contains local-only defaults:

```dotenv
GOOSE_DBSTRING=postgres://user:password@localhost:5432/coredb?sslmode=disable
KAFKA_ADDR=localhost:9092
```

The Compose services publish PostgreSQL on `localhost:5432` and Kafka on `localhost:9092`. For local development, copy `.env.example` to `.env`. Never put real passwords, bank details, or other secrets in committed files.

## Stopping services and preserving data

Stop Compose services while retaining the PostgreSQL data volume:

```powershell
docker compose down
```

Start them again with `docker compose up -d --wait postgres kafka`. To deliberately erase the local database and start fresh, use `docker compose down -v`; this deletes the named PostgreSQL volume and its data.

## Project layout

```text
migrations/       PostgreSQL schema migrations
scripts/          Migration, demo, simulator, and test runners
src/kafka/        Kafka producer and consumer
src/repositories/ PostgreSQL access and migration runner
src/services/     Outbox and transaction-saga logic
src/simulator/    Local simulated bank adapter
src/workers/      Payment, bank response, DLQ, relay, reconciliation workers
test/             Unit and opt-in Kafka/PostgreSQL integration tests
```

## Continuous integration

GitHub Actions runs on Node.js 20, checks the dependency audit, executes unit and integration tests, applies migrations, and runs all end-to-end scenarios using the same free Docker Compose dependencies. The workflow is in `.github/workflows/ci.yml`.

## GitHub publishing

After confirming you have permission to publish the original repository's code:

1. Create a new empty repository on GitHub. Do not initialize it with a README, license, or `.gitignore` because this folder already contains project files.
2. In PowerShell, from this project directory, initialize Git and make your first commit:

   ```powershell
   git init
   git add .
   git status
   git commit -m "Prepare local payment switch simulator"
   ```

3. Add your new GitHub repository as `origin` and push the `main` branch:

   ```powershell
   git branch -M main
   git remote add origin https://github.com/YOUR-USERNAME/YOUR-REPOSITORY.git
   git push -u origin main
   ```

Review `git status` before committing. `.env`, `node_modules`, and local test output are ignored; do not force-add secrets. Keep any required attribution or license from the original author.
