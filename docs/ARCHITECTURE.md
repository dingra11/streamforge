# Architecture: Event observability console

Go HTTP producer, asynchronous journal consumer, one-minute aggregations and live WebSocket updates.

```text
HTTP producer → validate → journal fsync → bounded pending queue
             → Go consumer → idempotent aggregate updates
             → HTTP analytics + WebSocket snapshots → browser
Optional: Kafka broker → consumer group → PostgreSQL transaction
```

## Implementation boundaries

| Module | Responsibility |
|---|---|
| `main.go` | Bootstrap and server configuration |
| `event.go` | Domain types and validation |
| `journal.go` | Journal, replay, queue, aggregation |
| `http.go` | REST routes and embedded frontend |
| `websocket.go` | Read-only snapshot transport |
| `backend_local.go`, `backend_kafka.go` | Build-tag backend selection |
| `main_test.go` | Persistence, HTTP and WebSocket regression |

The browser consumes the same APIs as programmatic clients. It does not simulate backend results. State specific to the dashboard (selected tab, filters, session log) lives in the browser; durable or authoritative state remains in the service. Native JavaScript keeps dependencies small and avoids a separate build server. See the README for consistency, security and scaling limitations.
