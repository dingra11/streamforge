# StreamForge — Event observability console

**Local-development engineering project** · v2 · [Architecture](docs/ARCHITECTURE.md) · [Operations](docs/OPERATIONS.md)

Go HTTP producer, asynchronous journal consumer, one-minute aggregations and live WebSocket updates.

## Product interface

The dashboard is responsive, uses native HTML/CSS/JavaScript with no frontend build step, and calls live backend endpoints. Visit `http://localhost:8300` after starting the project. Counters are measured locally; no sample metrics are hardcoded.

## Architecture

```text
HTTP producer → validate → journal fsync → bounded pending queue
             → Go consumer → idempotent aggregate updates
             → HTTP analytics + WebSocket snapshots → browser
Optional: Kafka broker → consumer group → PostgreSQL transaction
```

## Repository structure

| Path | Responsibility |
|---|---|
| `main.go` | Bootstrap and server configuration |
| `event.go` | Domain types and validation |
| `journal.go` | Journal, replay, queue, aggregation |
| `http.go` | REST routes and embedded frontend |
| `websocket.go` | Read-only snapshot transport |
| `backend_local.go`, `backend_kafka.go` | Build-tag backend selection |
| `main_test.go` | Persistence, HTTP and WebSocket regression |
| `frontend/index.html` | Accessible dashboard markup |
| `frontend/assets/style.css` | Project-specific visual system and responsive layout |
| `frontend/assets/app.js` | API client and interactive rendering |
| `docs/` | Architecture, operations and limitations |
| `scripts/` | Local validation helper |
| `Dockerfile`, `compose.yml` | Local container packaging |
| `README.md` | Setup, workflow, limitations |

## Walkthrough

1. Send a single event with a known ID. Submit the same ID again and inspect duplicate feedback.
2. Generate a batch of 20 events and watch the live stacked bars and composition chart.
3. Select a time range and export aggregated data to CSV.
4. Restart the process and verify the local journal replays the accepted events.

## Configuration

| Variable | Purpose | Default |
|---|---|---|
| `JOURNAL_PATH` | Local append-only storage | `data/events.jsonl` |
| `HOST`, `PORT` | Listener address | `127.0.0.1`, `8300` |
| `BACKEND` | Optional Kafka build selection | local |
| `KAFKA_BROKERS`, `DATABASE_URL` | External backend connectivity | see compose.kafka.yml |

## Setup, API usage and implementation limits


Default: HTTP ingestion -> fsync-backed append-only journal -> async Go consumer -> idempotent aggregate updates -> one-minute event-time windows -> WebSocket snapshots. Restart replays accepted and processed records; duplicates are ignored by event ID. Late events update their original window indefinitely. This implementation is single-process and uses no external services.

```sh
go run .
# or docker compose up --build
```

Open http://localhost:8300 and click Generate 20 events. The dashboard refreshes snapshots over WebSocket. API:

```sh
curl -X POST http://localhost:8300/events -H 'Content-Type: application/json' -d '{"id":"demo-1","entity":"device-1","type":"click","value":3}'
curl http://localhost:8300/analytics
curl http://localhost:8300/metrics
python3 loadgen.py --events 100 --clients 8
go test -race ./...
```

POST /events and /events/batch (array, max 500); GET /analytics?from=RFC3339&to=RFC3339 (window start bounds), GET /health, GET /metrics, WS /live. Set JOURNAL_PATH to change persistence file. Duplicate IDs with differing payloads preserve first accepted event. Batch acceptance is not atomic. Local journal grows unbounded; use only one process per journal. WebSocket implements a minimal read-only browser snapshot protocol (not a general-purpose WebSocket server). No authentication or TLS.

## Optional Kafka / PostgreSQL architecture

```sh
docker compose -f compose.kafka.yml up --build
```

The build-tagged Go backend publishes keyed events with broker acknowledgements, consumes as a consumer group, transactionally inserts a unique event ID and upserts its aggregate in PostgreSQL, commits Kafka offsets after database success, retries transient failures and sends malformed events to a dead-letter topic. API acceptance means broker acknowledgement, not completed processing; duplicate detection occurs in the consumer. The backend uses a single broker for development, not HA. The UI reads database snapshots; metrics include per-process counts and processed IDs. External dependencies have not been built or run in the offline packaging environment; Docker may require configuration or dependency fixes.

Manual integration check after startup: submit the same ID twice; poll /analytics until its count increases only once. Restart the app container, resubmit the ID and confirm it stays unchanged. Stop PostgreSQL, send an event, restart it and check processing recovers. For this optional mode, the broker and DB are not exposed on host ports by default. Development credentials are in Compose; replace them for any other environment. To compile outside Docker: `go mod tidy && go build -tags kafka .` then set BACKEND=kafka, KAFKA_BROKERS and DATABASE_URL. No committed go.sum because dependency downloads were unavailable in the packaging environment; `go mod tidy` creates it.

Limitations: no exactly-once delivery guarantee; idempotent database effects only. Consumer retries block later messages in that consumer; no production rebalance/failure test yet. Analytics queries on DB error can return an empty list (check /health). No schema registry, retention policy, auth or event-time watermark. Journal mode and Kafka mode do not share storage.


## Engineering validation

Run `./scripts/check.sh` from this directory after installing the documented dependencies. From the full suite, `scripts/test_browser.py` exercises actual dashboard interactions against running services; use disposable local data. See the suite's TEST_REPORT.md for verified configurations. Do not present optional external integrations as tested until you run them yourself.
