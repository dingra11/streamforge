#!/usr/bin/env bash
set -euo pipefail
cd /app
pids=()
start() { "$@" & pids+=("$!"); }
cleanup() { if ((${#pids[@]})); then kill "${pids[@]}" 2>/dev/null || true; wait "${pids[@]}" 2>/dev/null || true; fi; }
trap cleanup EXIT
trap 'exit 0' TERM INT
port=${PORT:-10000}
[[ "$port" =~ ^[0-9]+$ ]] || { echo 'Invalid PORT'; exit 1; }
if [[ ${DEMO_PUBLIC:-0} == 1 ]]; then
  auth='auth_basic off;'
else
  : "${DEMO_PASSWORD:?Set DEMO_PASSWORD or explicitly set DEMO_PUBLIC=1 for a shared synthetic demo}"
  printf 'reviewer:%s\n' "$(printf '%s\n' "$DEMO_PASSWORD" | openssl passwd -apr1 -stdin)" > /tmp/render-demo.htpasswd
  chmod 644 /tmp/render-demo.htpasswd
  unset DEMO_PASSWORD
  auth='auth_basic "Engineering demo"; auth_basic_user_file /tmp/render-demo.htpasswd;'
fi
backend=8300
start env HOST=127.0.0.1 PORT="$backend" BACKEND=local JOURNAL_PATH=/tmp/streamforge/events.jsonl RENDER_DEMO=1 streamforge

sed -e "s/__PORT__/$port/g" -e "s/__BACKEND__/$backend/g" -e "s|__AUTH__|$auth|g" /app/render_nginx.conf.template > /tmp/render-nginx.conf
# Wait for local services before opening the public listener.
ready=0
for i in $(seq 1 100); do
  for pid in "${pids[@]}"; do kill -0 "$pid" 2>/dev/null || { echo 'Internal process exited'; exit 1; }; done
  if curl -fsS --max-time 2 "http://127.0.0.1:$backend/health" >/dev/null; then ready=1; break; fi
  sleep .2
done
[[ $ready == 1 ]] || { echo 'Backend did not become ready'; exit 1; }
start nginx -c /tmp/render-nginx.conf -g 'daemon off;'
# If a process stops, exit so the hosting platform can restart the container.
wait -n "${pids[@]}" || true
exit 1
