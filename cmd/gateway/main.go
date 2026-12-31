package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/Charleschtsoi/token-ledger-gateway/internal/fefo"
	"github.com/Charleschtsoi/token-ledger-gateway/internal/shaper"
	"github.com/Charleschtsoi/token-ledger-gateway/internal/upstream"
	"github.com/redis/go-redis/v9"
)

type completionRequest struct {
	RequestID    string             `json:"request_id"`
	TenantID     string             `json:"tenant_id"`
	Tier         shaper.Tier        `json:"tier"`
	Model        string             `json:"model,omitempty"`
	Messages     []upstream.Message `json:"messages"`
	PromptTokens int64              `json:"prompt_tokens,omitempty"`
	MaxTokens    int64              `json:"max_tokens,omitempty"`
}

type grantRequest struct {
	GrantID    string `json:"grant_id"`
	TenantID   string `json:"tenant_id"`
	GrantType  string `json:"grant_type"`
	Initial    int64  `json:"initial_tokens"`
	TTLSeconds int64  `json:"ttl_seconds"`
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	redisAddr := envOr("REDIS_ADDR", "localhost:6379")
	apiKey := envOr("GROQ_API_KEY", os.Getenv("UPSTREAM_API_KEY"))
	model := envOr("GROQ_MODEL", envOr("UPSTREAM_MODEL", "llama-3.1-8b-instant"))
	baseURL := envOr("UPSTREAM_BASE_URL", "https://api.groq.com/openai/v1")
	profile := envOr("GATEWAY_PROFILE", "default")

	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})

	shCfg := shaper.DefaultConfig()
	if profile == "groq-free" {
		// Calibrate pool limits to Groq Free Tier (~7,200 TPM = 120 tok/s)
		shCfg.TPSMax = 120
		shCfg.BurstMax = 1500
		shCfg.MaxConcurrency = 10
		shCfg.MaxInFlightTok = 16000
	}
	sh := shaper.New(rdb, shCfg)
	ledger := fefo.New(rdb)

	upCfg := upstream.DefaultGroqConfig(apiKey, model)
	upCfg.BaseURL = baseURL
	llm := upstream.NewClient(upCfg)

	// In-memory async buffer for P2 batch jobs (production: Redis Streams / Kafka)
	p2Queue := make(chan completionRequest, 1000)

	// Background P2 Batch Pacer
	go func() {
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		for range ticker.C {
			select {
			case job := <-p2Queue:
				ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
				promptEst := job.PromptTokens
				if promptEst <= 0 {
					promptEst = upstream.EstimatePromptTokens(job.Messages)
				}
				maxTok := job.MaxTokens
				if maxTok <= 0 {
					maxTok = 256
				}
				est := promptEst + maxTok

				admit, err := sh.Admit(ctx, shaper.TierP2, est, 0)
				if err != nil || !admit.Allowed {
					cancel()
					p2Queue <- job // Re-enqueue politely when above 70% watermark
					continue
				}
				resv, err := ledger.Reserve(ctx, job.TenantID, job.RequestID, est, 180000, 0)
				if err != nil || !resv.Allowed {
					_, _ = sh.Reconcile(ctx, shaper.TierP2, est, 0)
					cancel()
					continue
				}

				res, err := llm.Complete(ctx, upstream.ChatRequest{
					Model:     job.Model,
					Messages:  job.Messages,
					MaxTokens: maxTok,
				}, promptEst)
				if err != nil {
					if errors.Is(err, upstream.ErrRateLimited) {
						sh.AIMD.Observe(int(res.LatencyMs), 1)
					}
					_, _ = sh.Reconcile(ctx, shaper.TierP2, est, 0)
					_, _ = ledger.Settle(ctx, job.TenantID, job.RequestID, 0, 0)
					log.Printf("[P2 PACER] upstream error for %s: %v", job.RequestID, err)
					cancel()
					continue
				}

				actual := res.Usage.TotalTokens
				_, _ = sh.Reconcile(ctx, shaper.TierP2, est, actual)
				_, _ = ledger.Settle(ctx, job.TenantID, job.RequestID, actual, 0)
				log.Printf("[P2 PACER] settled %s model=%s actual=%d latency=%dms mocked=%v",
					job.RequestID, res.Model, actual, res.LatencyMs, res.Mocked)
				cancel()
			default:
			}
		}
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":           "ok",
			"profile":          profile,
			"upstream_base":    baseURL,
			"upstream_model":   model,
			"upstream_mocked":  llm.IsMock(),
			"aimd_p2_cap_pct":  sh.AIMD.EffectivePct(),
			"p2_queue_depth":   len(p2Queue),
		})
	})

	// Seed or inspect FEFO credit grants
	mux.HandleFunc("/v1/grants", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.Method {
		case http.MethodPost:
			var req grantRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			nowMs := time.Now().UnixMilli()
			if req.TTLSeconds <= 0 {
				req.TTLSeconds = 3600
			}
			if req.GrantType == "" {
				req.GrantType = "MONTHLY"
			}
			g := fefo.Grant{
				GrantID:       req.GrantID,
				TenantID:      req.TenantID,
				GrantType:     req.GrantType,
				Initial:       req.Initial,
				EffectiveAtMs: nowMs - 1000,
				ExpiresAtMs:   nowMs + req.TTLSeconds*1000,
			}
			if err := ledger.AddGrant(r.Context(), g); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(g)

		case http.MethodGet:
			tenantID := r.URL.Query().Get("tenant_id")
			grantID := r.URL.Query().Get("grant_id")
			if tenantID == "" || grantID == "" {
				http.Error(w, "tenant_id and grant_id query params required", http.StatusBadRequest)
				return
			}
			g, err := ledger.GetGrant(r.Context(), tenantID, grantID)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			drift, _ := ledger.VerifyZeroDrift(r.Context(), tenantID)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"grant":        g,
				"tenant_drift": drift,
			})
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})

	mux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req completionRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if req.RequestID == "" {
			req.RequestID = fmt.Sprintf("req_%d", time.Now().UnixNano())
		}
		if req.Tier == "" {
			req.Tier = shaper.TierP0
		}
		if len(req.Messages) == 0 {
			req.Messages = []upstream.Message{{Role: "user", Content: "Provide a brief market update."}}
		}
		if req.MaxTokens <= 0 {
			req.MaxTokens = 256
		}

		// Lane Isolation: P2 enters async queue immediately (202 Accepted)
		if req.Tier == shaper.TierP2 {
			select {
			case p2Queue <- req:
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusAccepted)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"status":         "queued",
					"request_id":     req.RequestID,
					"lane":           "async_batch_pacer",
					"p2_queue_depth": len(p2Queue),
				})
			default:
				http.Error(w, "P2 batch queue full", http.StatusTooManyRequests)
			}
			return
		}

		// Interactive Fast Path (P0 / P1)
		ctx := r.Context()
		promptEst := req.PromptTokens
		if promptEst <= 0 {
			promptEst = upstream.EstimatePromptTokens(req.Messages)
		}
		est := promptEst + req.MaxTokens

		admit, err := sh.Admit(ctx, req.Tier, est, 0)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if !admit.Allowed {
			w.Header().Set("Retry-After", "1")
			http.Error(w, "rate limited: "+admit.Reason, http.StatusTooManyRequests)
			return
		}

		resv, err := ledger.Reserve(ctx, req.TenantID, req.RequestID, est, 180000, 0)
		if err != nil {
			_, _ = sh.Reconcile(ctx, req.Tier, est, 0)
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if !resv.Allowed {
			_, _ = sh.Reconcile(ctx, req.Tier, est, 0)
			http.Error(w, "insufficient credits: "+resv.Status, http.StatusPaymentRequired)
			return
		}

		// Proxy to Groq (or mock fallback if GROQ_API_KEY is unset)
		res, err := llm.Complete(ctx, upstream.ChatRequest{
			Model:     req.Model,
			Messages:  req.Messages,
			MaxTokens: req.MaxTokens,
		}, promptEst)
		if err != nil {
			if errors.Is(err, upstream.ErrRateLimited) {
				sh.AIMD.Observe(int(res.LatencyMs), 1)
				w.Header().Set("Retry-After", "2")
				http.Error(w, err.Error(), http.StatusTooManyRequests)
			} else {
				http.Error(w, err.Error(), http.StatusBadGateway)
			}
			_, _ = sh.Reconcile(ctx, req.Tier, est, 0)
			_, _ = ledger.Settle(ctx, req.TenantID, req.RequestID, 0, 0)
			return
		}

		// Feed real P0 latency back into AIMD P2 controller
		if req.Tier == shaper.TierP0 {
			sh.AIMD.Observe(int(res.LatencyMs), 0)
		}

		actual := res.Usage.TotalTokens
		_, _ = sh.Reconcile(ctx, req.Tier, est, actual)
		settle, _ := ledger.Settle(ctx, req.TenantID, req.RequestID, actual, 0)

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"request_id":      req.RequestID,
			"tier":            req.Tier,
			"model":           res.Model,
			"mocked":          res.Mocked,
			"latency_ms":      res.LatencyMs,
			"aimd_p2_cap_pct": sh.AIMD.EffectivePct(),
			"reserved":        est,
			"usage":           res.Usage,
			"content":         res.Content,
			"settle":          settle,
		})
	})

	addr := envOr("GATEWAY_ADDR", ":8080")
	modeLabel := "LIVE GROQ"
	if llm.IsMock() {
		modeLabel = "MOCK (set GROQ_API_KEY for live Groq)"
	}
	log.Printf("token-ledger-gateway listening on %s | profile=%s | upstream=%s | model=%s",
		addr, profile, modeLabel, model)
	log.Fatal(http.ListenAndServe(addr, mux))
}
