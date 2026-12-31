# token-ledger-gateway

> **Live Interactive Demo (No Setup Needed):** **[Launch the Executive & Technical Simulator](https://charleschtsoi.github.io/token-ledger-gateway/simulator/)**
>
> **About this project:** A **self-learning project** demonstrating how a Hong Kong financial group can safely share one central AI engine across multiple business units—**keeping VIP client conversations fast** while **making sure promotional AI credits never go to waste**. Includes a clickable **Interactive Simulator** designed for senior management and a working **fail-safe backend demo** that runs with zero API keys.

---

## The Business Challenge (In Plain English)

Imagine three departments inside a Hong Kong financial group sharing **one central AI platform** with a fixed speed limit:

| Priority | Department | What They Do | What Matters Most |
| :---: | :--- | :--- | :--- |
| **VIP (P0)** | **Wealth Advisory** | Live client portfolio meetings & Q&A | **Instant answers (< 0.8 seconds).** Any slowdown hurts client trust. |
| **Standard (P1)** | **Retail Support** | Customer service live chat | **Fast replies**, graceful slowdown only during extreme peaks. |
| **Background (P2)** | **Compliance Back-Office** | Overnight / bulk PDF document scanning | **Complete every document reliably**—a few extra seconds of waiting doesn't matter. |

Without smart traffic control and accounting, two expensive problems happen every week:

1. **The "Traffic Jam" Problem:** Compliance uploads thousands of PDFs at once, saturating the shared AI engine. Suddenly, **Wealth Advisors sitting in front of VIP clients experience 3-second delays or error screens.**
2. **The "Wasted Voucher" Problem:** The bank holds both **short-term promotional credits** (expiring soon) and **monthly subscription credits**. If requests spend the wrong bucket—or refund unused estimates to the wrong bucket—promotional credits expire unused while paid plans get drained early, and Finance cannot reconcile the bill.

---

## Our Two Business Safeguards

### Safeguard 1: The Express Highway Lane (VIP Speed Protection)

Instead of letting bulk PDFs crowd the same lane as live client chats, the gateway introduces three simple rules:
- **A Polite Waiting Room for Bulk Jobs:** Compliance uploads enter a durable waiting room (`202 Accepted`) instead of competing directly with live advisors. Nothing is ever dropped—even if the AI vendor temporarily hiccups, jobs retry automatically and report clear status.
- **The 70% Rule (Borrow Idle Capacity Safely):** When the bank is quiet (e.g., 2:00 AM), Compliance automatically uses up to 70% of the AI engine for fast scanning. The instant live client traffic pushes total load above 70%, Compliance pauses politely so Wealth Advisors always have a wide-open express lane.
- **Automatic Cruise Control:** If VIP Advisor wait time ever creeps above 0.5 seconds (or the AI vendor sends a busy warning), the gateway instantly cuts Compliance speed in half within 1 second.

#### Visual Proof: Before vs. After During a Compliance Bulk Upload

**BEFORE (Unprotected Shared Pool):** Compliance's bulk upload overwhelms the shared quota. VIP Advisor wait time rockets to **2,971 ms** (nearly 4× slower than the 800 ms target) and VIP Advisors get **13 error screens**.

![Before — Unprotected Shared AI Pool](./docs/images/demo-1-unprotected-problem.png)

**AFTER (Protected Express Lane ON):** Under the **exact same Compliance surge**, bulk PDFs wait safely in the Compliance Waiting Room (`198,210 tokens` buffered). VIP Advisor wait time stays green and flat at **356 ms** with **zero errors**.

![After — Protected Express Lane Gateway](./docs/images/demo-2-protected-solution.png)

---

### Safeguard 2: The Milk Carton + Hotel Deposit Rule (Smart Credit Spending)

Because nobody knows how long an AI answer will be until it finishes writing, our financial ledger works like a **grocery store + hotel deposit**:

1. **Milk Carton Rule (Soonest-Expiring First / FEFO):** Just as a store sells milk expiring tomorrow before next month's carton, every request automatically spends **soonest-expiring promotional vouchers first**, then Monthly plans, then Annual reserves.
2. **Smart Hotel Deposit Refund (Reverse-FEFO):** Before the AI starts replying, the gateway places a temporary deposit hold for the maximum expected length. When the reply finishes shorter than expected, the unused deposit is refunded to the **longer-life Monthly plan first**—so the expiring Promotional voucher stays 100% used!
3. **Audit-Ready Books (Zero Drift):** If a voucher expires while a request is already running, tokens actually used are honored, while any unused refund is cleanly recorded as `EXPIRED` (never resurrected). Every single token is logged in a permanent PostgreSQL financial audit trail where `Total Granted == Spent + Held + Available + Expired` (`DRIFT: 0`).

#### Visual Proof: Smart Voucher Spending & Zero-Drift Financial Audit Log

Below, request `req_001` held `15,000` tokens across **G1 Promo Voucher (`12,000`)** and **G2 Monthly Plan (`3,000`)**, used `12,750` tokens, and automatically refunded all `2,250` unused tokens back to **G2 Monthly**—leaving **G1 Promo 100% utilized** with `DRIFT: 0 tok (AUDIT PASS)`:

![Smart Credit Spending and Financial Audit Log](./docs/images/demo-3-fefo-smart-spending.png)

---

## Executive Summary of Outcomes

| Business Metric | Without Gateway | With `token-ledger-gateway` |
| :--- | :--- | :--- |
| **VIP Wealth Advisor Speed (during bulk uploads)** | Spikes to **2,900+ ms** (Client complaints) | Stays flat at **~350 ms** (Well under 800 ms target) |
| **VIP Error Rate During Spikes** | Frequent busy errors (`429`) | **0 VIP errors** |
| **Compliance Bulk Uploads** | Can fail silently or time out | Safely buffered in durable queue with auto-retry & live status tracking |
| **Promotional Credit Utilization** | Often expires unused due to wrong order/refunds | **100% earliest-expiring first** with smart reverse refund |
| **Finance & HK Compliance Audit** | Manual spreadsheets & drift | **Immutable append-only ledger** (`DRIFT: 0 tokens`) |

---

## Try the Interactive Demo (No Technical Setup Needed!)

1. Download or clone this repository and double-click **[simulator/index.html](./simulator/index.html)** in any web browser.
2. Click the **3 Guided 1-Click Demos** at the top of the screen:
   - **Demo 1:** Watch an unprotected Compliance upload slow down VIP Advisors.
   - **Demo 2:** Turn Protection ON and watch VIP speed stay flat and green.
   - **Demo 3:** Watch a promotional voucher drain first while unused deposits refund back to the Monthly plan.

---

<details>
<summary><strong>For Engineering &amp; Architecture Teams (System Diagram, Tech Stack, Live Backend Demo &amp; Tests)</strong></summary>

### Architecture Overview

Full technical deep dives:
- [Step 1 — High-Level Architecture & Lane Isolation](./docs/architecture.md)
- [Step 2 — Sub-Minute TPM Traffic Shaping, AIMD & Output Token Metering](./docs/traffic-shaping.md)
- [Step 3 — FEFO Credit Ledger Schema, Atomic Lua & Mid-Flight Expiry](./docs/fefo-ledger.md)

```mermaid
flowchart TB
    subgraph Clients["Internal Lines of Business"]
        P0["P0: Wealth Advisory (Interactive)"]
        P1["P1: Retail Support (Interactive)"]
        P2["P2: Compliance Back-Office (Batch)"]
    end

    subgraph Ingress["Gateway Edge & Lane Isolation"]
        GW["API Gateway (Auth, Tokenize, request_id)"]
        FAST["Interactive Fast Path (P0 / P1 Sync)"]
        BQ["Durable P2 Redis Stream + Retry/DLQ"]
        PACER["P2 Batch Pacer & Worker"]
    end

    subgraph TrafficControl["Control Plane A: Traffic Shaping"]
        SHAPER["Sub-Minute TPM & Concurrency Shaper (Redis Lua)"]
        ADAPT["AIMD Latency & 429 Controller"]
    end

    subgraph CreditControl["Control Plane B: FEFO Credit Accounting"]
        HOT_FEFO["Atomic FEFO Engine (Redis + Lua)"]
        REAPER["Crash/Timeout Reservation Reaper"]
        LEDGER[("Durable Financial Ledger (PostgreSQL)")]
    end

    subgraph Inference["Shared Inference Pool"]
        ROUTER["OpenAI-Compatible Router (Groq / Sample Mock)"]
    end

    P0 --> GW
    P1 --> GW
    P2 --> GW
    GW -->|"P0 / P1"| FAST
    GW -->|"P2 (202 + /v1/jobs/{id})"| BQ
    BQ --> PACER

    FAST --> SHAPER
    FAST --> HOT_FEFO
    PACER --> SHAPER
    PACER --> HOT_FEFO
    FAST --> ROUTER
    PACER --> ROUTER
    ROUTER -.->|"Latency / 429"| ADAPT
    ADAPT -.->|"Dynamic P2 Cap"| SHAPER
    HOT_FEFO -.->|"Redis Streams (ACK after COMMIT)"| LEDGER
    REAPER --> HOT_FEFO
```

### Tech Stack
- **Gateway, Pacer & Sink:** Go (`cmd/gateway`, `internal/shaper`, `internal/fefo`, `internal/batch`, `internal/pgsink`, `internal/upstream`)
- **Hot-Path Atomicity:** Redis 7 (AOF) + embedded Lua scripts (`scripts/lua/`)
- **Durable Financial Audit Ledger:** PostgreSQL 16 (`db/migrations/001_init_ledger.sql`)
- **Upstream LLM:** OpenAI-compatible client preconfigured for **Groq Free Tier** (`llama-3.1-8b-instant`) with built-in **zero-API-key sample HK finance mode** and fail-safe `429`/`503` fault injection.

### Quick Start (Run Tests & Live Fail-Safe Demo)

**1. Run all 17 unit, concurrency (`-race`) & failure-injection tests (no Docker needed):**
```bash
go test -v -race ./...
```

**2. Run the full live stack (Redis + PostgreSQL + Gateway) with zero API key needed:**
```bash
docker compose up -d --wait

# Terminal 1: Start gateway (omit GROQ_API_KEY for sample finance mode + fail-safe testing)
DATABASE_URL="postgres://gateway:gateway_dev_password@localhost:5432/token_ledger?sslmode=disable" \
  GATEWAY_PROFILE="groq-free" \
  go run ./cmd/gateway

# Terminal 2: Run automated E2E demo (P0 Reverse-FEFO + P2 durable queue + 429 fail-safe + Postgres audit check)
./scripts/demo_e2e.sh
```

*(To switch from sample finance responses to live Groq Free Tier inference, simply `export GROQ_API_KEY="gsk_your_key"` before running `go run ./cmd/gateway`.)*

### Project Progress
- [x] **Step 1:** High-level architecture & sync/async lane isolation ([docs/architecture.md](./docs/architecture.md))
- [x] **Step 2:** Traffic Shaper, sub-minute TPM math & output token metering ([docs/traffic-shaping.md](./docs/traffic-shaping.md))
- [x] **Step 3:** FEFO credit ledger schema, Lua scripts & mid-flight expiry ([docs/fefo-ledger.md](./docs/fefo-ledger.md))
- [x] **Step 4:** Executive-friendly interactive web simulator ([simulator/index.html](./simulator/index.html))
- [x] **Step 5:** Runnable Go prototype with Redis Streams P2 Retry/DLQ, PostgreSQL ledger sink, Groq integration & no-API-key fail-safe demo ([scripts/demo_e2e.sh](./scripts/demo_e2e.sh))

</details>

---

## License

This project is licensed under the [MIT License](./LICENSE).
