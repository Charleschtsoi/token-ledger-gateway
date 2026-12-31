package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/Charleschtsoi/token-ledger-gateway/internal/fefo"
	"github.com/Charleschtsoi/token-ledger-gateway/internal/shaper"
	"github.com/redis/go-redis/v9"
)

type completionRequest struct {
	RequestID    string      `json:"request_id"`
	TenantID     string      `json:"tenant_id"`
	Tier         shaper.Tier `json:"tier"`
	PromptTokens int64       `json:"prompt_tokens"`
	MaxTokens    int64       `json:"max_tokens"`
}

func main() {
	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "localhost:6379"
	}

	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	sh := shaper.New(rdb, shaper.DefaultConfig())
	ledger := fefo.New(rdb)

	// In-memory async buffer for P2 batch jobs (production: Redis Streams / Kafka)
	p2Queue := make(chan completionRequest, 1000)

	// Background P2 Batch Pacer
	go func() {
		ticker := time.NewTicker(200 * time.Millisecond)
		defer ticker.Stop()
		for range ticker.C {
			select {
			case job := <-p2Queue:
				ctx := context.Background()
				est := job.PromptTokens + job.MaxTokens
				admit, err := sh.Admit(ctx, shaper.TierP2, est, 0)
				if err != nil || !admit.Allowed {
					// Re-enqueue politely when above 70% watermark
					p2Queue <- job
					continue
				}
				resv, err := ledger.Reserve(ctx, job.TenantID, job.RequestID, est, 180000, 0)
				if err != nil || !resv.Allowed {
					_, _ = sh.Reconcile(ctx, shaper.TierP2, est, 0)
					continue
				}
				// Simulate batch inference finishing at 65% of max_tokens
				actual := job.PromptTokens + int64(float64(job.MaxTokens)*0.65)
				_, _ = sh.Reconcile(ctx, shaper.TierP2, est, actual)
				_, _ = ledger.Settle(ctx, job.TenantID, job.RequestID, actual, 0)
				log.Printf("[P2 PACER] settled %s actual=%d", job.RequestID, actual)
			default:
			}
		}
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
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

		// Lane Isolation: P2 enters async queue immediately (202 Accepted)
		if req.Tier == shaper.TierP2 {
			select {
			case p2Queue <- req:
				w.WriteHeader(http.StatusAccepted)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"status":     "queued",
					"request_id": req.RequestID,
					"lane":       "async_batch_pacer",
				})
			default:
				http.Error(w, "P2 batch queue full", http.StatusTooManyRequests)
			}
			return
		}

		// Interactive Fast Path (P0 / P1)
		ctx := r.Context()
		est := req.PromptTokens + req.MaxTokens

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

		// Simulated streaming completion (60% of max_tokens used)
		actual := req.PromptTokens + int64(float64(req.MaxTokens)*0.60)
		_, _ = sh.Reconcile(ctx, req.Tier, est, actual)
		settle, _ := ledger.Settle(ctx, req.TenantID, req.RequestID, actual, 0)

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"request_id":    req.RequestID,
			"tier":          req.Tier,
			"reserved":      est,
			"actual_tokens": actual,
			"settle":        settle,
		})
	})

	addr := ":8080"
	log.Printf("token-ledger-gateway listening on %s (redis=%s)", addr, redisAddr)
	log.Fatal(http.ListenAndServe(addr, mux))
}
