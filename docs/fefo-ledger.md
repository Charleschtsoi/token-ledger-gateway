# Step 3: FEFO Credit Ledger & Accounting

This document specifies **Control Plane B (FEFO Credit Accounting)** for `token-ledger-gateway`. Its job is to ensure customers always consume their **earliest-expiring credit grants first (FEFO)** with zero double-spending, single-digit millisecond P0 hot-path latency, and a financial-grade immutable audit trail.

---

## 1. Why FEFO + LLM Streaming Is Tricky

A tenant (e.g., an institutional client or internal LoB) can hold overlapping grants simultaneously:

| Grant ID | Type | Remaining | Effective (UTC) | Expires (UTC) | Consumption Priority |
| :--- | :--- | ---: | :--- | :--- | :---: |
| `G1` | Promo Credit | `500,000` | `2026-12-01T00:00:00Z` | `2027-01-05T15:59:59Z` *(HKT Jan 5 23:59:59)* | **1st** |
| `G2` | Monthly Plan | `5,000,000` | `2027-01-01T00:00:00Z` | `2027-01-31T15:59:59Z` | **2nd** |
| `G3` | Annual Rollover | `2,000,000` | `2026-06-01T00:00:00Z` | `2027-03-31T15:59:59Z` | **3rd** |

Three constraints make naive `UPDATE credit_grants SET remaining = remaining - X` in PostgreSQL fail:
1. **Row-Lock Contention:** Concurrent P0, P1, and P2 requests for the same tenant would serialize on the same `G1` row in Postgres, spiking P0 TTFT.
2. **Unknown Output Length:** Total cost isn't known until streaming finishes, requiring a two-phase `RESERVE -> SETTLE` flow.
3. **Audit & Compliance:** In a Hong Kong financial group, every reserved, settled, refunded, and expired token must reconcile to zero drift (`initial == settled + remaining + expired`).

---

## 2. Two-Tier Storage Architecture

We split **hot-path concurrency control** from **durable financial bookkeeping**:

```mermaid
sequenceDiagram
    participant GW as Gateway / Pacer
    participant Redis as Hot-Path FEFO Engine (Redis + Lua)
    participant Stream as Ledger Event Stream (Redis Streams)
    participant PG as Durable Financial Ledger (PostgreSQL)

    GW->>Redis: 1. RESERVE(tenant, req_id, est_cost)
    Note over Redis: Atomic Lua using Redis TIME<br/>Walk grants by expires_at ASC<br/>Save slices [(G1,3000),(G2,2000)]
    Redis-->>GW: 200 OK (Reservation Slices)
    Redis-)Stream: Emit RESERVE event (async)

    Note over GW: Stream LLM inference & measure actual_cost = 3,200

    GW->>Redis: 2. SETTLE(tenant, req_id, actual_cost=3200)
    Note over Redis: Atomic Lua<br/>Refund 1,800 in REVERSE FEFO (G2 first!)<br/>Check if G1/G2 expired mid-flight
    Redis-->>GW: 200 OK (Settled)
    Redis-)Stream: Emit SETTLE / RELEASE / EXPIRE events

    Stream->>PG: Consumer Group commits idempotent ledger_entries
```

- **Hot Path (Redis + Lua, sharded by `tenant_id`):** Single-threaded atomic execution per tenant shard gives `< 2 ms` P0 reservation latency with zero race conditions.
- **Durable Ledger (PostgreSQL):** Append-only source of truth fed via Redis Streams consumer groups (ACKed only after Postgres `COMMIT`), with idempotent unique keys so retries never duplicate accounting entries.

---

## 3. Data Model

### A. PostgreSQL Durable Schema (Source of Truth)

```sql
CREATE TABLE credit_grants (
    grant_id          UUID PRIMARY KEY,
    tenant_id         TEXT NOT NULL,
    grant_type        TEXT NOT NULL CHECK (grant_type IN ('PROMO', 'MONTHLY', 'ANNUAL', 'ADJUSTMENT')),
    initial_tokens    BIGINT NOT NULL CHECK (initial_tokens > 0),
    remaining_tokens  BIGINT NOT NULL CHECK (remaining_tokens >= 0),
    effective_at      TIMESTAMPTZ NOT NULL,
    expires_at        TIMESTAMPTZ NOT NULL,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (expires_at > effective_at)
);

-- Fast FEFO lookup and cold-start Redis hydration
CREATE INDEX idx_grants_fefo
    ON credit_grants (tenant_id, expires_at ASC, grant_id ASC)
    WHERE remaining_tokens > 0;

-- Immutable append-only financial audit log
CREATE TABLE ledger_entries (
    entry_id          BIGSERIAL PRIMARY KEY,
    request_id        TEXT NOT NULL,
    tenant_id         TEXT NOT NULL,
    grant_id          UUID NOT NULL REFERENCES credit_grants(grant_id),
    event_type        TEXT NOT NULL CHECK (event_type IN ('GRANT', 'RESERVE', 'SETTLE', 'RELEASE', 'EXPIRE', 'OVERDRAFT')),
    delta_tokens      BIGINT NOT NULL, -- negative for consumption/reserve/expire, positive for grant/release
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Strict idempotency against stream redelivery
    UNIQUE (request_id, grant_id, event_type)
);
```

> **Timezone Rule:** All grant boundaries are stored in **UTC** (`TIMESTAMPTZ`). Business expirations defined in Hong Kong Time (e.g., `2027-01-05 23:59:59+08:00`) are converted to UTC at grant creation.

### B. Redis Hot-Path Keys (Co-located via `{tenant_id}` Hash Tag)

Using `{tenant_id}` hash tags guarantees all keys for a tenant live on the same Redis Cluster slot so Lua scripts execute atomically:

| Key | Type | Purpose |
| :--- | :--- | :--- |
| `fefo:{tenant_id}:grants` | `ZSET` | Active `grant_id`s scored by `expires_at_unix_ms` (ascending = FEFO order) |
| `fefo:{tenant_id}:grant:{grant_id}` | `HASH` | `remaining`, `effective_at_ms`, `expires_at_ms` |
| `fefo:{tenant_id}:resv:{request_id}` | `HASH` | `status` (`OPEN`/`SETTLED`), `reserved_total`, `slices` (JSON `[{grant_id, amount, expires_at_ms}, ...]`) |
| `fefo:reaper:deadlines` | `ZSET` | Active `{tenant_id}:{request_id}` scored by `reap_at_ms` (`now + 180s`) |

---

## 4. Two-Phase FEFO Algorithm (with Reverse-FEFO Refund)

### Worked Example
Suppose a tenant has `G1 = 3,000` (expires Jan 5) and `G2 = 100,000` (expires Jan 31).
A request arrives with `reserve_amount = 5,000` tokens (`prompt + max_tokens`).

#### Phase 1: Atomic `RESERVE` (Forward FEFO)
1. **Idempotency:** If `resv:{request_id}` already exists, return its stored slices.
2. **Authoritative Clock:** Read `now_ms` from `redis.call('TIME')` (never trust gateway node local clocks).
3. **Walk `ZRANGEBYSCORE fefo:{tenant_id}:grants (now_ms +inf`:**
   - Skip grants where `effective_at_ms > now_ms` or `remaining <= 0`.
   - Take `3,000` from `G1` (now `G1.remaining = 0`).
   - Take `2,000` from `G2` (now `G2.remaining = 98,000`).
4. **All-or-Nothing Check:** If total gathered `< 5,000`, **abort without mutating anything** and return `402 Insufficient Credits`.
5. **Commit in Redis:** Deduct slices, save `resv:{request_id}` with slices `[(G1, 3000), (G2, 2000)]`, add to `fefo:reaper:deadlines`, and `XADD` a `RESERVE` event.

#### Phase 2: Atomic `SETTLE` (Reverse-FEFO Refund!)
The LLM finishes and reports `actual_cost = 3,200` tokens (`1,800` excess to refund).

- **Wrong way:** Refund `1,800` to `G1` → wastes `G2` while leaving `1,800` tokens sitting on `G1` that is about to expire!
- **Correct way (Reverse-FEFO / LIFO Refund):** Walk the reservation slices **backwards** (latest-expiring first):
  1. Start with `G2` (slice = `2,000`): refund `1,800` back to `G2` (`G2.remaining` becomes `99,800`; net `G2` spent = `200`).
  2. Excess is now `0` → `G1` stays fully consumed (`3,000` spent).
- **Result:** Earliest-expiring `G1` is completely burned before touching `G2`, preserving maximum credit value for the customer.

#### What if `actual_cost > reserved_total`? (Rare, e.g., P0 p90 estimate undershoot)
- Do **not** fail an already-delivered P0 response.
- Inside `SETTLE`, draw the extra `delta = actual_cost - reserved_total` in forward FEFO order from remaining active grants.
- If the tenant has zero remaining balance, record an `OVERDRAFT` ledger entry (settled against their next grant/invoice) and flag the tenant for immediate block on subsequent requests.

---

## 5. Critical Edge Cases & Failure Modes

### Edge Case 1: Mid-Flight Grant Expiration
- **Scenario:** A request reserves `3,000` from `G1` at `23:59:55Z`. The stream finishes at `00:00:05Z` (5 seconds after `G1` expired) having used only `2,000` tokens.
- **Policy:**
  - The `2,000` actually consumed tokens are **honored** against `G1` (the request was admitted before expiry).
  - When refunding the unused `1,000` tokens to `G1`, Lua checks `G1.expires_at_ms <= now_ms`:
    - **Do NOT** return `1,000` to `G1.remaining` (that would resurrect expired credits).
    - Instead, emit an `EXPIRE` ledger entry of `1,000` for `G1`.
- **Invariant preserved:** `G1.initial (3,000) == settled (2,000) + expired (1,000) + remaining (0)`.

### Edge Case 2: Gateway Crash / Leaked Reservation (Reservation Reaper)
- If a gateway worker crashes mid-stream and never calls `SETTLE`, the reserved tokens would stay locked forever.
- Every `RESERVE` registers a deadline (`now + 180s`, refreshed via heartbeat for long streams) in `fefo:reaper:deadlines`.
- A background **Reservation Reaper** polls expired deadlines, invokes `SETTLE(actual_cost=0)` (or partial metered usage if recorded), releases the locked tokens (respecting mid-flight expiry), and emits a `RELEASE` event.

### Edge Case 3: Clock Skew Across Gateway Nodes
- Gateway instances can drift by tens of milliseconds even with NTP.
- All expiry comparisons (`effective_at_ms <= now_ms < expires_at_ms`) execute inside Redis Lua using **`redis.call('TIME')`**, giving every node a single consistent clock.

### Edge Case 4: Redis Failover & Ledger Reconciliation
- **Durability:** Redis runs with AOF (`appendfsync everysec`) + replication, and ledger events are pushed to Redis Streams inside the same Lua script as the balance mutation.
- **Cold-Start Recovery:** If Redis state is lost, the gateway pauses admissions for the affected shard and hydrates `fefo:{tenant_id}:grants` from PostgreSQL `credit_grants` where `remaining_tokens > 0 AND expires_at > now()`.
- **Continuous Reconciliation:** A scheduled reconciler verifies every 5 minutes that for each tenant:
  $$\text{Redis.remaining} + \text{Redis.open\_reservations} == \text{Postgres.credit\_grants.remaining\_tokens}$$
  Any drift triggers an alert and automated audit diff against `ledger_entries`.
