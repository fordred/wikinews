#!/usr/bin/env bash
# Runtime smoke against the real Worker runtime (wrangler dev / workerd):
# fetch routes + scheduled handler, network-free render paths only.
# CI step: runtime-smoke job in worker-ci. Local use (from repo root,
# after `npm ci` in worker/):
#   bash scripts/runtime-smoke.sh
# Env overrides: RUNTIME_SMOKE_PORT (default 8799), ADMIN_TOKEN
# (default smoke-token). The __scheduled check polls live Wikipedia via
# the Worker, so it needs network egress like CI (audit policy there).
set -euo pipefail

PORT="${RUNTIME_SMOKE_PORT:-8799}"
export ADMIN_TOKEN="${ADMIN_TOKEN:-smoke-token}"

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT/worker"

LOG="$(mktemp -t wikinews-wrangler-dev.XXXXXX.log)"
npx wrangler dev --port "$PORT" --test-scheduled >"$LOG" 2>&1 &
PID=$!

cleanup() {
  local rc=$?
  kill "$PID" 2>/dev/null || true
  wait "$PID" 2>/dev/null || true
  if [ "$rc" -ne 0 ]; then
    echo "--- wrangler dev log ---" >&2
    cat "$LOG" >&2
  fi
  rm -f "$LOG"
}
trap cleanup EXIT

BASE="http://127.0.0.1:$PORT"
ok=""
for _ in $(seq 1 30); do
  if curl -sf "$BASE/robots.txt" >/dev/null; then ok=1; break; fi
  sleep 2
done
if [ -z "$ok" ]; then echo "wrangler dev did not come up"; exit 1; fi

curl -sf "$BASE/robots.txt" | grep -q "Sitemap:"
curl -sf "$BASE/robots.txt" | grep -q "Disallow: /__admin/"
# Network-free render paths in the real runtime: archive pages are pure
# date math, and a far-future date renders the no-news shell without any
# upstream call.
curl -sf "$BASE/archive" | grep -q ">2002<"
curl -sf "$BASE/archive/2026" | grep -q ">2026<"
test "$(curl -s -o /tmp/wikinews-no-news.html -w '%{http_code}' "$BASE/990101")" = "404"
grep -q "No news for this date." /tmp/wikinews-no-news.html
grep -q '<span class="dis">Tomorrow →</span>' /tmp/wikinews-no-news.html
curl -sf -D - "$BASE/sw.js" -o /dev/null | grep -qi "content-security-policy: default-src 'none'; connect-src 'self'"
test "$(curl -s -o /dev/null -w '%{http_code}' "$BASE/__admin/status")" = "403"
curl -sf -H "Authorization: Bearer $ADMIN_TOKEN" "$BASE/__admin/status" | grep -q '"today"'
test "$(curl -s -o /dev/null -w '%{http_code}' "$BASE/__scheduled?cron=*%20*%20*%20*%20*")" = "200"

echo "runtime smoke OK"
