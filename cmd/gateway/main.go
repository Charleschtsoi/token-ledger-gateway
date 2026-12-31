package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/Charleschtsoi/token-ledger-gateway/internal/batch"
	"github.com/Charleschtsoi/token-ledger-gateway/internal/fefo"
	"github.com/Charleschtsoi/token-ledger-gateway/internal/pgsink"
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
	MaxTokens     int64              `json:"max_tokens,omitempty"`
	MaxAttempts   int                `json:"max_attempts,omitempty"`
	SimulateError string             `json:"simulate_error,omitempty"`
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
	ctx := context.Background()
	redisAddr := envOr("REDIS_ADDR", "localhost:6379")
	pgDSN := os.Getenv("DATABASE_URL")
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

	// Durable P2 Batch Queue backed by Redis Streams (replaces volatile in-memory channel)
	p2Queue := batch.NewQueue(rdb, "pacer-1")
	if err := p2Queue.EnsureGroup(ctx); err != nil {
		log.Printf("[WARN] could not initialize P2 consumer group (is Redis running?): %v", err)
	}

	// Optional PostgreSQL Durable Financial Ledger Sink (enabled when DATABASE_URL is set)
	var pgStore *pgsink.PostgresStore
	if pgDSN != "" {
		var err error
		pgStore, err = pgsink.OpenPostgres(ctx, pgDSN)
		if err != nil {
			log.Printf("[WARN] PostgreSQL unavailable (%v); continuing with Redis Streams outbox", err)
		} else {
			defer pgStore.Close()
			sinkWorker := pgsink.NewWorker(rdb, pgStore, "sink-1")
			if err := sinkWorker.EnsureGroup(ctx); err != nil {
				log.Printf("[WARN] ledger sink group init failed: %v", err)
			} else {
				log.Printf("[LEDGER SINK] Connected to PostgreSQL; consuming %s", fefo.LedgerStreamKey)
				go func() {
					for {
						n, err := sinkWorker.ProcessBatch(context.Background(), 25, time.Second)
						if err != nil {
							log.Printf("[LEDGER SINK] retryable error: %v", err)
							time.Sleep(time.Second)
						} else if n > 0 {
							log.Printf("[LEDGER SINK] committed %d events to PostgreSQL", n)
						}
					}
				}()
			}
		}
	}

	// Background Reservation Reaper (cleans up leaked reservations from crashed workers)
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			if reaped, err := ledger.ReapExpiredReservations(context.Background(), time.Now().UnixMilli()); err == nil && reaped > 0 {
				log.Printf("[REAPER] cleaned up %d expired reservations", reaped)
			}
		}
	}()

	upCfg := upstream.DefaultGroqConfig(apiKey, model)
	upCfg.BaseURL = baseURL
	llm := upstream.NewClient(upCfg)

	// Background Durable P2 Batch Pacer with Retry/Backoff & DLQ
	go func() {
		for {
			msgID, job, ok, err := p2Queue.Dequeue(context.Background(), 500*time.Millisecond)
			if err != nil {
				time.Sleep(500 * time.Millisecond)
				continue
			}
			if !ok {
				continue
			}

			jobCtx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
			nowMs := time.Now().UnixMilli()

			// Respect backoff window without burning attempts
			if job.NotBeforeMs > nowMs {
				_, _ = p2Queue.RequeueOrDLQ(jobCtx, msgID, job, "backoff_pending", true, true, nowMs)
				cancel()
				time.Sleep(250 * time.Millisecond)
				continue
			}

			promptEst := job.PromptTokens
			if promptEst <= 0 {
				promptEst = upstream.EstimatePromptTokens(job.Messages)
			}
			maxTok := job.MaxTokens
			if maxTok <= 0 {
				maxTok = 256
			}
			est := promptEst + maxTok

			admit, err := sh.Admit(jobCtx, shaper.TierP2, est, 0)
			if err != nil || !admit.Allowed {
				reason := "P2_DEFERRED"
				if err != nil {
					reason = err.Error()
				} else {
					reason = admit.Reason
				}
				_, _ = p2Queue.RequeueOrDLQ(jobCtx, msgID, job, reason, true, true, nowMs)
				cancel()
				time.Sleep(250 * time.Millisecond)
				continue
			}

			attemptReqID := fmt.Sprintf("%s:try%d", job.RequestID, job.Attempt+1)
			resv, err := ledger.Reserve(jobCtx, job.TenantID, attemptReqID, est, 180000, 0)
			if err != nil || !resv.Allowed {
				_, _ = sh.Reconcile(jobCtx, shaper.TierP2, est, 0)
				reason := "INSUFFICIENT_CREDITS"
				retryable := false
				if err != nil {
					reason = err.Error()
					retryable = true
				}
				status, _ := p2Queue.RequeueOrDLQ(jobCtx, msgID, job, reason, retryable, false, nowMs)
				log.Printf("[P2 PACER] job=%s reserve failed (%s) -> status=%s", job.RequestID, reason, status)
				cancel()
				continue
			}

			_ = p2Queue.MarkProcessing(jobCtx, job.RequestID, job.Attempt+1)

			res, err := llm.Complete(jobCtx, upstream.ChatRequest{
				Model:         job.Model,
				Messages:      job.Messages,
				MaxTokens:     maxTok,
				SimulateError: job.SimulateError,
			}, promptEst)
			if err != nil {
				if errors.Is(err, upstream.ErrRateLimited) {
					sh.AIMD.Observe(int(res.LatencyMs), 1)
				}
				_, _ = sh.Reconcile(jobCtx, shaper.TierP2, est, 0)
				_, _ = ledger.Settle(jobCtx, job.TenantID, attemptReqID, 0, 0)
				// Re-enqueue rejected/failed upstream job with exponential backoff (or DLQ after max attempts)
				status, _ := p2Queue.RequeueOrDLQ(jobCtx, msgID, job, err.Error(), true, false, time.Now().UnixMilli())
				log.Printf("[P2 PACER] job=%s upstream failed (%v) -> status=%s", job.RequestID, err, status)
				cancel()
				continue
			}

			actual := res.Usage.TotalTokens
			_, _ = sh.Reconcile(jobCtx, shaper.TierP2, est, actual)
			_, _ = ledger.Settle(jobCtx, job.TenantID, attemptReqID, actual, 0)
			_ = p2Queue.AckCompleted(jobCtx, msgID, job, res.Model, res.Content, actual)
			log.Printf("[P2 PACER] completed job=%s model=%s actual=%d latency=%dms mocked=%v",
				job.RequestID, res.Model, actual, res.LatencyMs, res.Mocked)
			cancel()
		}
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":             "ok",
			"profile":            profile,
			"upstream_base":      baseURL,
			"upstream_model":     model,
			"upstream_mocked":    llm.IsMock(),
			"postgres_connected": pgStore != nil,
			"aimd_p2_cap_pct":    sh.AIMD.EffectivePct(),
			"p2_stream_len":      p2Queue.Depth(r.Context()),
		})
	})

	// Poll P2 async batch job status, result, or failure reason: GET /v1/jobs/{request_id}
	mux.HandleFunc("/v1/jobs/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		reqID := strings.TrimPrefix(r.URL.Path, "/v1/jobs/")
		if reqID == "" {
			http.Error(w, "request_id path parameter required", http.StatusBadRequest)
			return
		}
		state, found, err := p2Queue.GetStatus(r.Context(), reqID)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if !found {
			http.Error(w, "job not found", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(state)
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
			if pgStore != nil {
				if err := pgStore.UpsertGrant(r.Context(), g); err != nil {
					http.Error(w, "postgres grant write failed: "+err.Error(), http.StatusInternalServerError)
					return
				}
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

		// Lane Isolation: P2 persists durably into Redis Streams & returns 202 + poll URL
		if req.Tier == shaper.TierP2 {
			msgID, err := p2Queue.Enqueue(r.Context(), batch.Job{
				RequestID:     req.RequestID,
				TenantID:      req.TenantID,
				Model:         req.Model,
				Messages:      req.Messages,
				PromptTokens:  req.PromptTokens,
				MaxTokens:     req.MaxTokens,
				MaxAttempts:   req.MaxAttempts,
				SimulateError: req.SimulateError,
			})
			if err != nil {
				http.Error(w, "failed to enqueue P2 job: "+err.Error(), http.StatusServiceUnavailable)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status":     "queued",
				"request_id": req.RequestID,
				"stream_id":  msgID,
				"lane":       "durable_redis_stream",
				"status_url": "/v1/jobs/" + req.RequestID,
			})
			return
		}

		// Interactive Fast Path (P0 / P1)
		reqCtx := r.Context()
		promptEst := req.PromptTokens
		if promptEst <= 0 {
			promptEst = upstream.EstimatePromptTokens(req.Messages)
		}
		est := promptEst + req.MaxTokens

		admit, err := sh.Admit(reqCtx, req.Tier, est, 0)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if !admit.Allowed {
			w.Header().Set("Retry-After", "1")
			http.Error(w, "rate limited: "+admit.Reason, http.StatusTooManyRequests)
			return
		}

		resv, err := ledger.Reserve(reqCtx, req.TenantID, req.RequestID, est, 180000, 0)
		if err != nil {
			_, _ = sh.Reconcile(reqCtx, req.Tier, est, 0)
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if !resv.Allowed {
			_, _ = sh.Reconcile(reqCtx, req.Tier, est, 0)
			http.Error(w, "insufficient credits: "+resv.Status, http.StatusPaymentRequired)
			return
		}

		// Proxy to Groq (or sample-data mock fallback if GROQ_API_KEY is unset)
		res, err := llm.Complete(reqCtx, upstream.ChatRequest{
			Model:         req.Model,
			Messages:      req.Messages,
			MaxTokens:     req.MaxTokens,
			SimulateError: req.SimulateError,
		}, promptEst)
		if err != nil {
			if errors.Is(err, upstream.ErrRateLimited) {
				sh.AIMD.Observe(int(res.LatencyMs), 1)
				w.Header().Set("Retry-After", "2")
				http.Error(w, err.Error(), http.StatusTooManyRequests)
			} else {
				http.Error(w, err.Error(), http.StatusBadGateway)
			}
			_, _ = sh.Reconcile(reqCtx, req.Tier, est, 0)
			_, _ = ledger.Settle(reqCtx, req.TenantID, req.RequestID, 0, 0)
			return
		}

		// Feed real P0 latency back into AIMD P2 controller
		if req.Tier == shaper.TierP0 {
			sh.AIMD.Observe(int(res.LatencyMs), 0)
		}

		actual := res.Usage.TotalTokens
		_, _ = sh.Reconcile(reqCtx, req.Tier, est, actual)
		settle, _ := ledger.Settle(reqCtx, req.TenantID, req.RequestID, actual, 0)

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
	log.Printf("token-ledger-gateway listening on %s | profile=%s | upstream=%s | postgres=%v",
		addr, profile, modeLabel, pgStore != nil)
	log.Fatal(http.ListenAndServe(addr, mux))
}
