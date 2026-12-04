# Operations guide

## Acceptance walkthrough

1. Send a single event with a known ID. Submit the same ID again and inspect duplicate feedback.
2. Generate a batch of 20 events and watch the live stacked bars and composition chart.
3. Select a time range and export aggregated data to CSV.
4. Restart the process and verify the local journal replays the accepted events.

## Troubleshooting

- Confirm port 8300 is free before starting. Use `lsof -i :8300` on macOS.
- Check server logs and the browser Network panel for unsuccessful API calls.
- Restart with a fresh test data directory when reproducing persistence tests. Never delete production data to troubleshoot.
- Run `./scripts/check.sh` after modifying source.
- Use the README to configure external dependencies and benchmark commands.

## Deployment boundary

Bind to loopback for local development. Before public deployment implement authentication, TLS, appropriate authorization, rate limits, observability, secret rotation and retention policies. External integrations require independent verification.
