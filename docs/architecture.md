# High-Level Architecture — `token-ledger-gateway`

## 1. Problem Summary

A Hong Kong financial group operates a central LLM inference gateway shared by three internal lines of business (LoBs):

| Tier | Line of Business | Workload Pattern | Primary Objective |
| :--- | :--- | :--- | :--- |
| **P0** | Wealth Advisory | Interactive streaming | Strict TTFT & TPOT latency SLOs; zero degradation from lower tiers |
| **P1** | Retail Support | Interactive streaming | Good interactive latency; degrades gracefully under heavy load |
| **P2** | Compliance Back-Office | Batch document ingestion | High throughput, latency-tolerant, async/retryable; never starves P0 |

Two hard constraints govern the gateway:
1. **Shared TPM Ceiling:** The underlying GPU cluster / upstream LLM API pool enforces a strict Tokens-Per-Minute (TPM) ceiling (plus physical GPU prefill / KV-cache concurrency limits).
2. **FEFO Credit Accounting:** Customers hold multiple monthly and promotional token credit grants with different expiration dates. Consumption must strictly follow **First-Expiring, First-Out (FEFO)** with an auditable financial ledger.

---

## 2. High-Level Architecture Diagram

```mermaid
flowchart TB
    subgraph Clients["Internal Lines of Business"]
        P0["P0: Wealth Advisory (Interactive)"]
        P1["P1: Retail Support (Interactive)"]
        P2["P2: Compliance Back-Office (Batch)"]
    end

    subgraph Ingress["Gateway Edge & Lane Isolation"]
        GW["API Gateway (Auth, Tokenize Prompt, Assign request_id)"]
        FAST["Interactive Fast Path (P0 / P1 Sync Stream)"]
        BQ["Durable Batch Queue (P2 Async Buffer)"]
        PACER["P2 Batch Pacer & Worker Pool"]
    end

    subgraph TrafficControl["Control Plane A: Traffic Shaping & Pool Protection"]
        SHAPER["Priority TPM & Concurrency Shaper (Redis / Sub-minute Buckets)"]
        ADAPT["Adaptive Load Shedder (TTFT p99 & Queue-Depth Feedback)"]
    end

    subgraph CreditControl["Control Plane B: FEFO Credit Accounting"]
        HOT_FEFO["Hot-Path FEFO Engine (Redis + Lua Atomic Reserve/Settle)"]
        REAPER["Reservation Reaper (Crash / Timeout Cleanup)"]
        LEDGER[("Durable Financial Ledger (PostgreSQL Append-Only Audit)")]
    end

    subgraph Inference["Shared Inference Backend"]
        ROUTER["Inference Router & Usage Meter"]
        POOL["Shared GPU Cluster / Upstream LLM APIs (Strict TPM Ceiling)"]
    end

    P0 --> GW
    P1 --> GW
    P2 --> GW

    GW -->|"P0 / P1"| FAST
    GW -->|"P2 (202 Accepted)"| BQ
    BQ --> PACER

    FAST -->|"1. Admit (TPM + Concurrency)"| SHAPER
    FAST -->|"2. Reserve FEFO (prompt + max_tokens)"| HOT_FEFO
    PACER -->|"1. Poll Spare Capacity"| SHAPER
    PACER -->|"2. Reserve FEFO"| HOT_FEFO

    FAST -->|"3. Stream Inference"| ROUTER
    PACER -->|"3. Execute Batch"| ROUTER
    ROUTER --> POOL

    ROUTER -->|"4. Actual Usage (Settle + Reverse-FEFO Refund)"| HOT_FEFO
    ROUTER -->|"4. Reconcile Actual TPM"| SHAPER
    ROUTER -.->|"TTFT / Queue / 429 Telemetry"| ADAPT
    ADAPT -.->|"Dynamic P2 Throttle / Pause"| SHAPER

    HOT_FEFO -.->|"Async Idempotent Events (Outbox / Stream)"| LEDGER
    REAPER -->|"Expire Leaked Reservations"| HOT_FEFO
```

---

## 3. Core Architectural Decisions

### A. Physical Lane Isolation (Sync Fast Path vs. Async Batch Path)
- **P0 and P1** travel through a synchronous streaming fast path with dedicated connection and worker pools.
- **P2 (Compliance Batch)** is **never** allowed to compete synchronously on the same request threads. Ingress validates and buffers P2 into a durable queue (returning `202 Accepted` or applying controlled backpressure). A **Batch Pacer** drains P2 only when the traffic shaper confirms spare headroom.

### B. Separating Traffic Shaping from Financial Accounting
- **Control Plane A (Traffic Shaper)** protects *shared physical/API capacity* (TPM + GPU concurrency/KV-cache). It operates at **sub-minute granularity** (e.g., 1-second buckets) so P2 cannot burn a full 60-second TPM quota in 2 seconds and starve P0 for the remaining 58 seconds.
- **Control Plane B (FEFO Credit Engine)** protects *customer commercial balances*. Keeping it decoupled from TPM shaping avoids conflating a tenant's credit balance with global GPU saturation.

### C. Two-Phase Reserve -> Settle on Both Control Planes
Because LLM output length is unknown before generation:
1. **Pre-flight (Reserve):** At admission, reserve `R = prompt_tokens + max_tokens` (or a conservative estimate) in both the TPM shaper and the FEFO credit engine.
2. **Post-flight (Settle):** When streaming finishes, reconcile with `actual_tokens = prompt_tokens + completion_tokens`:
   - Return unused TPM tokens to the shaper.
   - Refund unused credit tokens in **reverse FEFO order** (later-expiring grants are refunded first so earliest-expiring grants remain consumed).

### D. Low-Latency Hot Path + Auditable Durable Ledger
- Hitting a relational database with row locks on every P0 request would degrade TTFT and create lock contention under P2 spikes.
- The **Hot-Path FEFO Engine** executes atomic reservations/settlements in Redis (via Lua scripts, sharded by `tenant_id`), while emitting idempotent `RESERVE` / `SETTLE` / `RELEASE` / `EXPIRE` events to an append-only **PostgreSQL Financial Ledger** for compliance, billing, and periodic reconciliation.
- A **Reservation Reaper** releases expired in-flight reservations if a worker crashes or a client disconnects mid-stream.

### E. Closed-Loop Latency Protection (Adaptive Shedding)
- Token counts alone don't capture GPU prefill saturation (e.g., a 100k-token P2 compliance PDF can stall P0 TTFT even when total TPM is below 100%).
- The **Adaptive Load Shedder** monitors real-time upstream TTFT p99, queue depth, and upstream 429s, dynamically lowering P2's allowed concurrency and TPM cap the moment latency pressure appears.

---

## 4. Open Design Questions (Next Steps)
1. **Numbers & SLOs:** What is our target TPM ceiling, P0/P1/P2 traffic ratio, and TTFT SLO?
2. **Traffic Shaper Mechanics:** Exact priority reservation math (hard P0 floor vs. work-conserving borrowing) and P2 chunking/concurrency limits.
3. **FEFO Edge Cases:** Handling mid-flight grant expiration, partial multi-grant splits, and Redis-to-Postgres reconciliation drift.
