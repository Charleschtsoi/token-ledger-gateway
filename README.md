# token-ledger-gateway

> **Note:** This is a **self-learning system design & engineering project** exploring production-grade LLM infrastructure patterns. We are starting with the core architecture and design docs, and will soon make it **more interactive** (live traffic-spike simulator, FEFO credit burn-down visualizer, and runnable demos).

A reference architecture and prototype for a centralized LLM inference gateway in a Hong Kong financial group—combining **priority-aware TPM traffic shaping** with **FEFO (First-Expiring, First-Out) token credit accounting**.

---

## Goal & Problem Statement

A financial group shares a single GPU cluster / upstream LLM API pool (with a strict **Tokens-Per-Minute (TPM)** ceiling) across three internal lines of business:

| Tier | Line of Business | Workload Pattern | Execution Lane | Objective |
| :--- | :--- | :--- | :--- | :--- |
| **P0** | Wealth Advisory | Interactive streaming | Sync Fast Path | Strict TTFT & TPOT latency SLOs; zero degradation from lower tiers |
| **P1** | Retail Support | Interactive streaming | Sync Fast Path | Low interactive latency; graceful degradation under heavy load |
| **P2** | Compliance Back-Office | Batch document ingestion | Async Batch Queue | High throughput, latency-tolerant; never starves P0 |

### What this project solves
1. **Zero P0 Degradation Under P2 Spikes:** Physically separate P0/P1 (synchronous streaming) from P2 (asynchronous buffered batching + pacing), backed by sub-minute TPM buckets, hierarchical priority reservations, and closed-loop TTFT latency shedding.
2. **Strict FEFO Credit Consumption:** Customers purchase monthly and promotional token grants with different expiration dates. Every request reserves `prompt_tokens + max_tokens` across earliest-expiring grants first, settles actual usage on completion, and refunds unused tokens in **reverse FEFO order** (later-expiring grants refunded first) with an immutable audit trail.

---

## High-Level Architecture

See [docs/architecture.md](./docs/architecture.md) for the full design rationale and open questions.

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

## Expected Tech Stack

*(Planned stack as we iterate from design to an interactive prototype)*

| Layer | Expected Technology | Role |
| :--- | :--- | :--- |
| **Gateway & Pacer** | **Go** (or **TypeScript / Node.js**) | Low-latency streaming proxy, P0/P1 fast path, P2 batch pacer |
| **Hot-Path State & Shaping** | **Redis + Lua scripts** | Sub-minute TPM token buckets, concurrency caps, atomic FEFO reserve/settle |
| **Async Batch Queue** | **Redis Streams** / **Kafka** | Durable buffer decoupling P2 batch ingestion from P0/P1 |
| **Financial Ledger** | **PostgreSQL** | Append-only audit log (`RESERVE`, `SETTLE`, `RELEASE`, `EXPIRE`) & reconciliation |
| **Interactive Playground (Soon)** | **Web UI (HTML/JS or React)** | Live P2 spike simulator, real-time P0 TTFT charts, and FEFO grant burn-down explorer |
| **Observability & Load Testing** | **Prometheus / Grafana** & **k6** | Per-tier TTFT p99, shed rates, ledger drift checks |

---

## Roadmap

- [x] **Step 1:** High-level architecture & sync/async lane isolation ([docs/architecture.md](./docs/architecture.md))
- [x] **Step 2:** Deep dive — Traffic Shaper & sub-minute TPM reservation math ([docs/traffic-shaping.md](./docs/traffic-shaping.md))
- [x] **Step 3:** Deep dive — FEFO credit ledger schema, Lua scripts & mid-flight expiry edge cases ([docs/fefo-ledger.md](./docs/fefo-ledger.md))
- [x] **Step 4:** Interactive web simulator (trigger P2 spikes, watch P0 latency stay flat & FEFO grants drain in real time) ([simulator/index.html](./simulator/index.html))
- [x] **Step 5:** Runnable prototype with Redis + PostgreSQL and failure-injection tests ([cmd/gateway/main.go](./cmd/gateway/main.go), [scripts/lua/](./scripts/lua/), [db/migrations/](./db/migrations/))

---

## Quick Start

### 1. Run Unit, Concurrency (`-race`) & Failure-Injection Tests (No Docker Required)
Runs all embedded Redis Lua scripts (`tpm_admit.lua`, `tpm_reconcile.lua`, `fefo_reserve.lua`, `fefo_settle.lua`) against `miniredis`:

```bash
go test -v -race ./...
```

### 2. Run the Live Demo with Groq (Free Tier) + Redis + PostgreSQL

```bash
docker compose up -d

# Set your free Groq API key (omit GROQ_API_KEY to run in mock mode)
export GROQ_API_KEY="gsk_your_free_key_here"
export GATEWAY_PROFILE="groq-free"      # Tunes TPM ceiling to Groq's ~7.2k TPM free tier
export GROQ_MODEL="llama-3.1-8b-instant" # Or any Groq-hosted open model
export DATABASE_URL="postgres://gateway:gateway_dev_password@localhost:5432/token_ledger?sslmode=disable"

go run ./cmd/gateway
```

Seed two FEFO credit grants (soonest-expiring Promo `G1` + Monthly `G2`), send a P0 Wealth prompt, and test an async P2 Compliance job:

```bash
# 1. Seed Promo G1 (200 tokens, expires in 120s) & Monthly G2 (50,000 tokens, expires in 3600s)
curl -s -X POST http://localhost:8080/v1/grants -d '{"grant_id":"G1","tenant_id":"hk_wealth","grant_type":"PROMO","initial_tokens":200,"ttl_seconds":120}'
curl -s -X POST http://localhost:8080/v1/grants -d '{"grant_id":"G2","tenant_id":"hk_wealth","grant_type":"MONTHLY","initial_tokens":50000,"ttl_seconds":3600}'

# 2. Send a P0 Wealth Advisory request to Groq (reserves across G1+G2, settles real Groq usage with Reverse-FEFO refund!)
curl -s -X POST http://localhost:8080/v1/chat/completions \
  -d '{"tenant_id":"hk_wealth","tier":"P0","max_tokens":300,"messages":[{"role":"user","content":"Summarize key risks in Hong Kong bond yields in 2 sentences."}]}' | jq .

# 3. Enqueue a durable P2 Compliance batch job (Redis Streams + Retry/DLQ) & poll its status
curl -s -X POST http://localhost:8080/v1/chat/completions \
  -d '{"request_id":"p2_doc_1","tenant_id":"hk_wealth","tier":"P2","max_tokens":200,"messages":[{"role":"user","content":"Extract AML risk keywords from this filing."}]}' | jq .
curl -s http://localhost:8080/v1/jobs/p2_doc_1 | jq .

# 4. Inspect G1 & G2 balances (G1 stays consumed; unused tokens refunded to G2!)
curl -s "http://localhost:8080/v1/grants?tenant_id=hk_wealth&grant_id=G1" | jq .
curl -s "http://localhost:8080/v1/grants?tenant_id=hk_wealth&grant_id=G2" | jq .
```

### 3. Open the Interactive Executive & Technical Simulator
Open [simulator/index.html](./simulator/index.html) directly in any browser (or host via GitHub Pages).

---

## License

This project is licensed under the [MIT License](./LICENSE).
