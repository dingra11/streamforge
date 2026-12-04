FROM golang:1.23-bookworm AS build
WORKDIR /src
COPY go.mod main.go event.go journal.go http.go websocket.go backend_local.go ./
COPY frontend ./frontend
RUN CGO_ENABLED=0 go build -o /streamforge .
FROM debian:bookworm-slim
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends nginx openssl curl && rm -rf /var/lib/apt/lists/*
COPY --from=build /streamforge /usr/local/bin/streamforge
ENV HOST=0.0.0.0 JOURNAL_PATH=/data/events.jsonl
COPY render_start.sh render_nginx.conf.template ./
EXPOSE 10000
CMD ["bash", "/app/render_start.sh"]
