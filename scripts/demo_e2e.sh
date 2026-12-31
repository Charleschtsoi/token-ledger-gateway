#!/usr/bin/env bash
set -euo pipefail

GATEWAY_URL="${GATEWAY_URL:-http://localhost:8080}"

echo "=== 1. Health Check (Redis + PostgreSQL + Sample/Live Upstream) ==="
curl -sf "$GATEWAY_URL/v1/health" | jq .

echo ""
echo "=== 2. Seed FEFO Credit Grants (G1 Promo 150 tok expires soon, G2 Monthly 50,000 tok) ==="
curl -sf -X POST "$GATEWAY_URL/v1/grants" \
  -d '{"grant_id":"G1","tenant_id":"hk_wealth","grant_type":"PROMO","initial_tokens":150,"ttl_seconds":120}' | jq '{grant_id: .GrantID, initial: .Initial, type: .GrantType}'
curl -sf -X POST "$GATEWAY_URL/v1/grants" \
  -d '{"grant_id":"G2","tenant_id":"hk_wealth","grant_type":"MONTHLY","initial_tokens":50000,"ttl_seconds":3600}' | jq '{grant_id: .GrantID, initial: .Initial, type: .GrantType}'

echo ""
echo "=== 3. P0 Wealth Advisory (Sync Express Lane + Reverse-FEFO Refund) ==="
# Reserves ~320 tokens across G1 (150) + G2 (~170), settles ~185 actual -> G1 stays fully spent, unused refunded to G2!
curl -sf -X POST "$GATEWAY_URL/v1/chat/completions" \
  -d '{"request_id":"p0_wealth_001","tenant_id":"hk_wealth","tier":"P0","max_tokens":300,"messages":[{"role":"user","content":"Summarize key risks in Hong Kong bond yields in 2 sentences."}]}' | jq '{request_id, tier, model, latency_ms, reserved, usage, settle, content}'

echo ""
echo "=== 4. Verify FEFO Balances After P0 (G1=0 remaining, G2 got Reverse-FEFO refund, drift=0) ==="
curl -sf "$GATEWAY_URL/v1/grants?tenant_id=hk_wealth&grant_id=G1" | jq '{grant_id: .grant.GrantID, remaining: .grant.Remaining, settled: .grant.Settled, drift: .tenant_drift}'
curl -sf "$GATEWAY_URL/v1/grants?tenant_id=hk_wealth&grant_id=G2" | jq '{grant_id: .grant.GrantID, remaining: .grant.Remaining, settled: .grant.Settled, drift: .tenant_drift}'

echo ""
echo "=== 5. P2 Compliance Batch Job (Durable Redis Stream -> Poll to COMPLETED) ==="
curl -sf -X POST "$GATEWAY_URL/v1/chat/completions" \
  -d '{"request_id":"p2_aml_001","tenant_id":"hk_wealth","tier":"P2","max_tokens":200,"messages":[{"role":"user","content":"Extract AML risk keywords from this compliance filing."}]}' | jq .
sleep 1
curl -sf "$GATEWAY_URL/v1/jobs/p2_aml_001" | jq '{request_id, status, attempt, actual_tokens, content}'

echo ""
echo "=== 6. FAIL-SAFE TEST: Simulated Upstream 429 on P2 (Retry -> Backoff -> DLQ + AIMD Throttle + Full Credit Refund) ==="
curl -sf -X POST "$GATEWAY_URL/v1/chat/completions" \
  -d '{"request_id":"p2_failsafe_429","tenant_id":"hk_wealth","tier":"P2","max_tokens":200,"max_attempts":2,"simulate_error":"429","messages":[{"role":"user","content":"Trigger simulated upstream 429 fail-safe"}]}' | jq .
sleep 3
echo "-> Polling failed P2 job (client sees FAILED + clear last_error, never silently dropped):"
curl -sf "$GATEWAY_URL/v1/jobs/p2_failsafe_429" | jq '{request_id, status, attempt, max_attempts, last_error}'
echo "-> Health check shows AIMD automatically lowered P2 cap after upstream 429:"
curl -sf "$GATEWAY_URL/v1/health" | jq '{aimd_p2_cap_pct, postgres_connected, upstream_mocked}'

echo ""
echo "=== 7. Verify Zero-Drift Financial Audit Check (Failed P2 refunded 100% of its FEFO hold!) ==="
curl -sf "$GATEWAY_URL/v1/grants?tenant_id=hk_wealth&grant_id=G2" | jq '{grant_id: .grant.GrantID, remaining: .grant.Remaining, reserved: .grant.Reserved, settled: .grant.Settled, drift: .tenant_drift}'

echo ""
echo "=== 8. Direct PostgreSQL Audit Ledger Verification ==="
if command -v docker >/dev/null 2>&1 && docker compose ps --status running 2>/dev/null | grep -q postgres; then
  sleep 1
  docker compose exec -T postgres psql -U gateway -d token_ledger -c \
    "SELECT grant_id, initial_tokens, remaining_tokens FROM credit_grants ORDER BY grant_id;"
  docker compose exec -T postgres psql -U gateway -d token_ledger -c \
    "SELECT request_id, grant_id, event_type, delta_tokens FROM ledger_entries ORDER BY entry_id ASC;"
else
  echo "(PostgreSQL container not detected; skipping direct psql dump)"
fi
