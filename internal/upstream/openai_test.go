package upstream_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Charleschtsoi/token-ledger-gateway/internal/upstream"
)

func TestGroqClientParsesExactUsage(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/chat/completions" {
			t.Fatalf("unexpected path: %s", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer test-groq-key" {
			t.Fatalf("missing bearer token")
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"model": "llama-3.1-8b-instant",
			"choices": []map[string]any{
				{"message": map[string]any{"role": "assistant", "content": "HSI closed up 1.2% today."}},
			},
			"usage": map[string]any{
				"prompt_tokens":     42,
				"completion_tokens": 18,
				"total_tokens":      60,
			},
		})
	}))
	defer srv.Close()

	cfg := upstream.DefaultGroqConfig("test-groq-key", "llama-3.1-8b-instant")
	cfg.BaseURL = srv.URL
	client := upstream.NewClient(cfg)

	res, err := client.Complete(context.Background(), upstream.ChatRequest{
		Messages:  []upstream.Message{{Role: "user", Content: "Summarize HSI today."}},
		MaxTokens: 200,
	}, 0)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Mocked {
		t.Fatalf("expected live upstream call, got mocked")
	}
	if res.Usage.TotalTokens != 60 || res.Usage.CompletionTokens != 18 {
		t.Fatalf("unexpected usage: %+v", res.Usage)
	}
	if res.Content != "HSI closed up 1.2% today." {
		t.Fatalf("unexpected content: %q", res.Content)
	}
}

func TestGroqClientReturnsTypedRateLimitOn429(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":{"message":"Rate limit reached for TPM"}}`))
	}))
	defer srv.Close()

	cfg := upstream.DefaultGroqConfig("test-groq-key", "llama-3.1-8b-instant")
	cfg.BaseURL = srv.URL
	client := upstream.NewClient(cfg)

	_, err := client.Complete(context.Background(), upstream.ChatRequest{
		Messages:  []upstream.Message{{Role: "user", Content: "Hello"}},
		MaxTokens: 100,
	}, 0)
	if !errors.Is(err, upstream.ErrRateLimited) {
		t.Fatalf("expected ErrRateLimited, got %v", err)
	}
}
