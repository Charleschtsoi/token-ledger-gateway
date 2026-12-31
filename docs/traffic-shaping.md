# Step 2: Traffic Shaping & P0 Latency Isolation

This document specifies **Control Plane A (Traffic Shaper & Pool Protection)** for `token-ledger-gateway`. Its sole job is to protect the shared GPU/API pool's **Tokens-Per-Minute (TPM)** ceiling and **P0 interactive latency (TTFT/TPOT)** from P2 batch spikes.

---

## 1. Anchor Numbers & SLOs

To make the math concrete, we design around an example Hong Kong financial group cluster:

| Parameter | Value | Notes |
| :--- | :--- | :--- |
| **Global TPM Ceiling** (`TPM_MAX`) | `1,200,000 tokens/min` | Equivalent to `20,000 tokens/sec` sustained refill |
| **Max Concurrent In-Flight Requests** | `200` | Protects GPU batch slots & upstream connection pool |
| **Max In-Flight Context Tokens** | `400,000 tokens` | Protects GPU KV-cache & prefill latency |
| **P0 SLO (Wealth Advisory)** | `TTFT p99 < 800 ms` | Interactive; zero shedding under normal P0 load |
| **P1 SLO (Retail Support)** | `TTFT p99 < 1,500 ms` | Interactive; graceful 429 with `Retry-After` under surge |
| **P2 SLO (Compliance Batch)** | Async / Best-effort | Buffered in queue; paused instantly on latency pressure |

---

## 2. Why Naive 60-Second TPM Windows Fail

If the gateway enforces a simple 60-second window of `1,200,000` tokens:
- At `t = 0s`, a P2 compliance batch spike arrives and consumes `1,200,000` tokens in 2 seconds.
- For the remaining **58 seconds**, the global TPM budget is empty—every P0 Wealth Advisory request hits `429` or stalls.

### Solution: Sub-Minute Token Bucket Pacing
Convert the 1-minute TPM ceiling into a **sub-second / 1-second refill token bucket** (GCRA or Redis Lua token bucket):
- **Global refill rate:** $R_{\text{global}} = \frac{\text{TPM\_MAX}}{60} = 20,000\text{ tokens/sec}$
- **Short burst ceiling:** Cap global burst accumulation to e.g. `2–3 seconds` of tokens (`40,000–60,000` tokens) so no burst can ever exhaust a full minute's upstream quota at once.

---

## 3. Hierarchical Priority Watermarks (Work-Conserving Borrowing)

Hard static partitioning (e.g., locking P2 to 25% forever) wastes GPU capacity at 2:00 AM when Wealth Advisory is quiet. Conversely, an unguarded shared pool lets P2 starve P0.

We use **priority admission watermarks** so P2 can borrow idle capacity while always leaving an instant safety cushion for P0:

```mermaid
flowchart LR
    subgraph Pool["Global 1s Pool Capacity (100% = 20,000 tok/s & 200 concurrent)"]
        direction LR
        Z1["0% - 70%: P0 + P1 + P2 (Work-Conserving Zone)"]
        Z2["70% - 90%: P0 + P1 Only (P2 Paused)"]
        Z3["90% - 100%: P0 Emergency Reserve (P1 Shed)"]
    end
    Z1 --> Z2 --> Z3
```

| Tier | Max Pool Utilization Allowed ($U_{\text{tpm}}$) | Max Concurrency Allowed ($U_{\text{conc}}$) | Action When Exceeded |
| :--- | :--- | :--- | :--- |
| **P2 (Batch)** | `< 70%` | `< 65%` (and P2 own cap `<= 25%` of slots) | **Defer** in Batch Pacer (leave in queue; no error to caller) |
| **P1 (Retail)** | `< 90%` | `< 85%` | **Shed** with HTTP `429` + `Retry-After` jitter |
| **P0 (Wealth)** | `<= 100%` | `<= 100%` | **Admit** using reserved 10–30% instant headroom |

**Why this works:**
- During off-peak hours (P0 + P1 = 5%), P2 automatically scales up to **65% of the entire cluster**—fast batch throughput with zero manual tuning.
- The moment P0 spikes, P0 immediately claims the reserved **30% headroom** with zero queuing, while P2 stops pulling new jobs on the very next 100ms tick.

---

## 4. Preventing GPU Prefill Head-of-Line (HoL) Blocking

TPM alone is not enough for LLMs. A single 100,000-token compliance PDF sent by P2 can lock GPU prefill compute and KV-cache for several seconds, spiking P0 TTFT even when total TPM is below 70%.

Two additional guardrails protect P0:
1. **P2 Document Chunking at Ingestion:** Compliance documents are split into bounded chunks (e.g., `<= 8,192` input tokens per inference call) before entering the Batch Pacer.
2. **P2 In-Flight Token Cap:** Regardless of TPM headroom, P2 can never hold more than `20%` of `MAX_IN_FLIGHT_TOKENS` (e.g., `80,000` active tokens) concurrently.

---

## 5. Two-Phase TPM Accounting (Reserve -> Reconcile)

Because `completion_tokens` is unknown until streaming finishes:

1. **Pre-Flight Reserve (at admission):**
   $$T_{\text{est}} = T_{\text{prompt}} + \text{est\_output}$$
   - For **P2**, use `max_tokens` (conservative, prevents batch overshooting).
   - For **P0/P1**, use `min(max_tokens, tier_p90_output)` so interactive users aren't falsely rejected by oversized client `max_tokens` defaults (e.g., `max_tokens=4096` when typical replies are `350` tokens).
   - Atomically deduct $T_{\text{est}}$ from the Redis token bucket and increment `in_flight_requests` + `in_flight_tokens` (with a safety TTL, e.g. 120s, in case a worker crashes).

2. **Post-Flight Reconcile (on stream end / error):**
   $$\Delta = T_{\text{actual}} - T_{\text{est}}$$
   - Decrement `in_flight_requests` and `in_flight_tokens`.
   - If $\Delta < 0$ (over-reserved): refund $|\Delta|$ back to the token bucket (capped at `bucket_capacity`).
   - If $\Delta > 0$ (under-reserved): deduct $\Delta$ from the bucket (brief negative balance paid back by the next refill ticks).

---

## 6. Closed-Loop Adaptive Shedding (AIMD P2 Pacer)

Static watermarks assume upstream GPU performance is constant, which isn't always true (noisy neighbors, model swaps, long prompts). We add a **TCP-like AIMD (Additive Increase, Multiplicative Decrease)** control loop to the P2 Batch Pacer:

- **Every 1 second**, read rolling 5-second metrics from the Inference Router:
  - `p0_ttft_p99_ms`
  - `upstream_429_rate`
- **Controller rules:**
  - **Healthy** (`p0_ttft_p99_ms < 500ms` and `upstream_429_rate == 0`):
    - Increase `p2_effective_cap` by **+5%** (up to the 70% watermark).
  - **Warning** (`500ms <= p0_ttft_p99_ms < 750ms` or `upstream_429_rate > 0`):
    - **Multiplicative Decrease:** cut `p2_effective_cap` by **50%** immediately.
  - **Critical** (`p0_ttft_p99_ms >= 750ms`):
    - **Circuit Break P2:** set `p2_effective_cap = 0` (complete pause) for a 5-second cooldown before ramping back up slowly.

This guarantees that even if upstream capacity unexpectedly drops by 40%, P2 automatically backs off within ~1 second and P0 stays inside its 800ms TTFT SLO.

---

## 7. Output Token Metering & Disconnect Fallback

Because `completion_tokens` is unknown until generation finishes, the **Inference Router** measures actual output tokens across three paths:

| Scenario | How `completion_tokens` Is Measured | Source of Truth |
| :--- | :--- | :--- |
| **Non-Streaming (P2 Batch)** | Read `usage.completion_tokens` directly from the upstream JSON response. | Upstream `usage` object |
| **Streaming (P0/P1 Normal)** | Request upstream streaming usage (`stream_options: {"include_usage": true}` in OpenAI/vLLM-compatible APIs) and read the final SSE `usage` chunk before closing the stream. | Upstream final SSE `usage` chunk |
| **Mid-Stream Disconnect / Abort** | As SSE chunks stream through, append emitted text deltas to a lightweight per-request buffer. If the client cancels or drops before the final `usage` chunk arrives, tokenize the buffered text locally (e.g., `tiktoken` / model tokenizer) to compute `completion_tokens`. | Local tokenizer fallback |

### TPM vs. Billing Token Weights
- **Control Plane A (TPM Shaper)** reconciles using **raw tokens** (`prompt_tokens + completion_tokens`) to match the upstream GPU/API rate limit.
- **Control Plane B (FEFO Ledger)** can optionally apply compute-weighted chargeback (e.g., `credit_cost = w_in * prompt_tokens + w_out * completion_tokens`) independently of TPM shaping.

