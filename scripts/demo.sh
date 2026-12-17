#!/usr/bin/env bash
set -euo pipefail

API_URL="${API_URL:-http://localhost:8080}"
RECEIVER_URL="${RECEIVER_URL:-http://localhost:9095}"
ADMIN_KEY="${ADMIN_KEY:-wh_admin_dev_key}"
DOCKER_BIN="${DOCKER_BIN:-docker}"
if ! command -v "$DOCKER_BIN" >/dev/null 2>&1 && [ -x /Applications/Docker.app/Contents/Resources/bin/docker ]; then
  DOCKER_BIN="/Applications/Docker.app/Contents/Resources/bin/docker"
fi

echo "==> Checking API readiness at $API_URL/readyz"
for i in $(seq 1 20); do
  if curl -sf "$API_URL/readyz" >/dev/null; then
    echo "API is ready."
    break
  fi
  sleep 1
done

curl -sf -X POST "$RECEIVER_URL/reset" >/dev/null

echo ""
echo "==> 1. Registering two customers (Acme & SlowCorp)"
ACME_JSON=$(curl -sf -X POST "$API_URL/v1/customers" \
  -H "X-Admin-Key: $ADMIN_KEY" -H "Content-Type: application/json" \
  -d '{"name":"Acme Payments"}')
ACME_KEY=$(echo "$ACME_JSON" | python3 -c "import sys,json; print(json.load(sys.stdin)['api_key'])")

SLOW_JSON=$(curl -sf -X POST "$API_URL/v1/customers" \
  -H "X-Admin-Key: $ADMIN_KEY" -H "Content-Type: application/json" \
  -d '{"name":"SlowCorp"}')
SLOW_KEY=$(echo "$SLOW_JSON" | python3 -c "import sys,json; print(json.load(sys.stdin)['api_key'])")

echo "Acme API Key: ${ACME_KEY:0:18}..."
echo "SlowCorp API Key: ${SLOW_KEY:0:18}..."

echo ""
echo "==> 2. Registering endpoints (ordered healthy + flaky + DLQ + slow)"
EP_OK=$(curl -sf -X POST "$API_URL/v1/endpoints" \
  -H "X-API-Key: $ACME_KEY" -H "Content-Type: application/json" \
  -d '{"url":"http://mock-receiver:9095/webhook/ok","event_types":["payment.success"],"max_retries":3,"timeout_ms":3000}')
EP_OK_ID=$(echo "$EP_OK" | python3 -c "import sys,json; print(json.load(sys.stdin)['endpoint']['id'])")
EP_OK_SECRET=$(echo "$EP_OK" | python3 -c "import sys,json; print(json.load(sys.stdin)['endpoint']['secret'])")
curl -sf -X PATCH "$API_URL/v1/endpoints/$EP_OK_ID" \
  -H "X-API-Key: $ACME_KEY" -H "Content-Type: application/json" \
  -d "{\"url\":\"http://mock-receiver:9095/webhook/ok?secret=$EP_OK_SECRET\"}" >/dev/null

curl -sf -X POST "$API_URL/v1/endpoints" \
  -H "X-API-Key: $ACME_KEY" -H "Content-Type: application/json" \
  -d '{"url":"http://mock-receiver:9095/webhook/flaky?fail_count=2","event_types":["order.created"],"max_retries":4,"timeout_ms":3000}' >/dev/null

EP_FAIL=$(curl -sf -X POST "$API_URL/v1/endpoints" \
  -H "X-API-Key: $ACME_KEY" -H "Content-Type: application/json" \
  -d '{"url":"http://mock-receiver:9095/webhook/fail","event_types":["invoice.failed"],"max_retries":1,"timeout_ms":2000}')
EP_FAIL_ID=$(echo "$EP_FAIL" | python3 -c "import sys,json; print(json.load(sys.stdin)['endpoint']['id'])")

curl -sf -X POST "$API_URL/v1/endpoints" \
  -H "X-API-Key: $SLOW_KEY" -H "Content-Type: application/json" \
  -d '{"url":"http://mock-receiver:9095/webhook/slow?delay_ms=4000","event_types":["batch.job"],"max_retries":3,"timeout_ms":8000}' >/dev/null

echo ""
echo "==> 3. Sending 5 ordered payment.success events + 1 idempotent duplicate"
for i in $(seq 1 5); do
  curl -sf -X POST "$API_URL/v1/events" \
    -H "X-API-Key: $ACME_KEY" -H "Content-Type: application/json" \
    -H "Idempotency-Key: demo-order-$i" \
    -d "{\"event_type\":\"payment.success\",\"payload\":{\"seq\":$i}}" >/dev/null
done
# Send duplicate with same Idempotency-Key:
DEDUP=$(curl -sf -X POST "$API_URL/v1/events" \
  -H "X-API-Key: $ACME_KEY" -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-order-1" \
  -d '{"event_type":"payment.success","payload":{"seq":1}}')
echo "Duplicate check deduplicated=$(echo "$DEDUP" | python3 -c "import sys,json; print(json.load(sys.stdin)['deduplicated'])")"

echo ""
echo "==> 4. Sending flaky order.created event (fails 2x 503, auto-retries, succeeds on 3rd attempt)"
FLAKY_EV=$(curl -sf -X POST "$API_URL/v1/events" \
  -H "X-API-Key: $ACME_KEY" -H "Content-Type: application/json" \
  -d '{"event_type":"order.created","payload":{"order_id":"ord_flaky_1"}}')
FLAKY_DEL_ID=$(echo "$FLAKY_EV" | python3 -c "import sys,json; print(json.load(sys.stdin)['deliveries'][0]['id'])")

echo ""
echo "==> 5. Sending invoice.failed event to HTTP 500 endpoint (exhausts retries -> DLQ)"
FAIL_EV=$(curl -sf -X POST "$API_URL/v1/events" \
  -H "X-API-Key: $ACME_KEY" -H "Content-Type: application/json" \
  -d '{"event_type":"invoice.failed","payload":{"invoice_id":"inv_99"}}')
FAIL_DEL_ID=$(echo "$FAIL_EV" | python3 -c "import sys,json; print(json.load(sys.stdin)['deliveries'][0]['id'])")

echo ""
echo "==> 6. Sending slow event & killing worker-1 mid-flight to verify crash recovery by worker-2"
SLOW_EV=$(curl -sf -X POST "$API_URL/v1/events" \
  -H "X-API-Key: $SLOW_KEY" -H "Content-Type: application/json" \
  -d '{"event_type":"batch.job","payload":{"job":"slow_crash_test"}}')
SLOW_DEL_ID=$(echo "$SLOW_EV" | python3 -c "import sys,json; print(json.load(sys.stdin)['deliveries'][0]['id'])")
sleep 1
echo "Killing worker-1..."
"$DOCKER_BIN" compose kill worker-1 >/dev/null 2>&1 || true

echo "Waiting for retries, DLQ transition, and worker-2 crash recovery..."
sleep 12

echo ""
echo "==> 7. Checking flaky delivery status & attempts:"
curl -sf "$API_URL/v1/deliveries/$FLAKY_DEL_ID" -H "X-API-Key: $ACME_KEY" | python3 -c "
import sys,json
d = json.load(sys.stdin)
print('Flaky status:', d['delivery']['status'], 'attempts:', len(d['attempts']))
"

echo "==> 8. Checking slow crash-recovered delivery status & attempts:"
curl -sf "$API_URL/v1/deliveries/$SLOW_DEL_ID" -H "X-API-Key: $SLOW_KEY" | python3 -c "
import sys,json
d = json.load(sys.stdin)
print('Slow crash-recovery status:', d['delivery']['status'], 'attempts:', [a['outcome'] for a in d['attempts']])
"

echo "==> 9. Fixing failing endpoint and manually replaying DLQ delivery:"
curl -sf -X PATCH "$API_URL/v1/endpoints/$EP_FAIL_ID" \
  -H "X-API-Key: $ACME_KEY" -H "Content-Type: application/json" \
  -d '{"url":"http://mock-receiver:9095/webhook/ok"}' >/dev/null
curl -sf -X POST "$API_URL/v1/deliveries/$FAIL_DEL_ID/replay" -H "X-API-Key: $ACME_KEY" >/dev/null
sleep 3
curl -sf "$API_URL/v1/deliveries/$FAIL_DEL_ID" -H "X-API-Key: $ACME_KEY" | python3 -c "
import sys,json
d = json.load(sys.stdin)
print('Replayed DLQ delivery status:', d['delivery']['status'], 'total attempts:', len(d['attempts']))
"

echo ""
echo "==> 10. Restarting worker-1 and verifying ordered sequence at receiver:"
"$DOCKER_BIN" compose start worker-1 >/dev/null 2>&1 || true
curl -sf "$RECEIVER_URL/received" | python3 -c "
import sys,json
recs = [r for r in json.load(sys.stdin)['records'] if r['event_type'] == 'payment.success']
print('Ordered payment.success seqs:', [r['payload']['seq'] for r in recs])
print('All HMAC verified:', all(r.get('verified') is True for r in recs))
"

echo ""
echo "==> Dashboard Stats:"
curl -sf "$API_URL/v1/dashboard/stats" | python3 -m json.tool
echo ""
echo "Dashboard UI : http://localhost:8080/dashboard"
echo "Prometheus   : http://localhost:9090"
echo "Grafana      : http://localhost:3000 (user: \${GRAFANA_ADMIN_USER:-admin})"
