FROM golang:1.23 AS build
WORKDIR /src
COPY go.mod main.go event.go journal.go http.go websocket.go backend_local.go ./
COPY frontend ./frontend
RUN CGO_ENABLED=0 go build -o /streamforge .
FROM debian:bookworm-slim
COPY --from=build /streamforge /usr/local/bin/streamforge
ENV HOST=0.0.0.0 JOURNAL_PATH=/data/events.jsonl
ENTRYPOINT ["streamforge"]
