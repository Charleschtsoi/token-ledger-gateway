package upstream

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// ErrRateLimited is returned when the upstream provider (e.g. Groq) responds with HTTP 429.
var ErrRateLimited = errors.New("upstream rate limited (HTTP 429)")

// Config configures an OpenAI-compatible upstream LLM provider (default: Groq).
type Config struct {
	BaseURL string // e.g. https://api.groq.com/openai/v1
	APIKey  string // GROQ_API_KEY or UPSTREAM_API_KEY; empty => mock mode
	Model   string // e.g. llama-3.1-8b-instant or openai/gpt-oss-120b
	Timeout time.Duration
}

// DefaultGroqConfig returns Groq's OpenAI-compatible endpoint defaults.
func DefaultGroqConfig(apiKey, model string) Config {
	if model == "" {
		model = "llama-3.1-8b-instant"
	}
	return Config{
		BaseURL: "https://api.groq.com/openai/v1",
		APIKey:  apiKey,
		Model:   model,
		Timeout: 30 * time.Second,
	}
}

type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type ChatRequest struct {
	Model         string    `json:"model,omitempty"`
	Messages      []Message `json:"messages"`
	MaxTokens     int64     `json:"max_tokens,omitempty"`
	SimulateError string    `json:"simulate_error,omitempty"` // Mock-only fail-safe testing: "429" | "503"
}

type Usage struct {
	PromptTokens     int64 `json:"prompt_tokens"`
	CompletionTokens int64 `json:"completion_tokens"`
	TotalTokens      int64 `json:"total_tokens"`
}

type ChatResult struct {
	Model     string `json:"model"`
	Content   string `json:"content"`
	Usage     Usage  `json:"usage"`
	LatencyMs int64  `json:"latency_ms"`
	Mocked    bool   `json:"mocked"`
}

// Client proxies chat completions to Groq (or any OpenAI-compatible API).
type Client struct {
	cfg        Config
	httpClient *http.Client
}

func NewClient(cfg Config) *Client {
	if cfg.Timeout <= 0 {
		cfg.Timeout = 30 * time.Second
	}
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	return &Client{
		cfg:        cfg,
		httpClient: &http.Client{Timeout: cfg.Timeout},
	}
}

func (c *Client) IsMock() bool {
	return c.cfg.APIKey == ""
}

// Complete sends a chat completion request and returns exact upstream token usage and latency.
func (c *Client) Complete(ctx context.Context, req ChatRequest, fallbackPromptTok int64) (ChatResult, error) {
	model := req.Model
	if model == "" {
		model = c.cfg.Model
	}
	maxTok := req.MaxTokens
	if maxTok <= 0 {
		maxTok = 256
	}

	// Fallback mock / sample-data mode when no GROQ_API_KEY is configured
	if c.IsMock() {
		start := time.Now()
		if req.SimulateError == "429" {
			return ChatResult{LatencyMs: 620, Mocked: true}, fmt.Errorf("%w: simulated upstream TPM 429", ErrRateLimited)
		}
		if req.SimulateError == "503" {
			return ChatResult{LatencyMs: 900, Mocked: true}, fmt.Errorf("upstream HTTP 503: simulated GPU pool unavailable")
		}

		compTok := int64(float64(maxTok) * 0.55)
		if compTok < 1 {
			compTok = 1
		}
		promptTok := fallbackPromptTok
		if promptTok <= 0 {
			promptTok = EstimatePromptTokens(req.Messages)
		}
		sampleContent := "[Sample HK Finance Output] Hong Kong Exchange Fund yields remain anchored to US Treasury curves under the Linked Exchange Rate System; key risks include Fed rate path volatility and mainland credit spreads."
		if len(req.Messages) > 0 && strings.Contains(strings.ToLower(req.Messages[len(req.Messages)-1].Content), "aml") {
			sampleContent = "[Sample Compliance Scan] Extracted 0 high-risk sanctions hits; 2 PEP review flags queued for Level-2 compliance analyst sign-off."
		}
		return ChatResult{
			Model:   model + " (sample-mock)",
			Content: sampleContent,
			Usage: Usage{
				PromptTokens:     promptTok,
				CompletionTokens: compTok,
				TotalTokens:      promptTok + compTok,
			},
			LatencyMs: time.Since(start).Milliseconds() + 45,
			Mocked:    true,
		}, nil
	}

	payload := map[string]any{
		"model":      model,
		"messages":   req.Messages,
		"max_tokens": maxTok,
	}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return ChatResult{}, err
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.BaseURL+"/chat/completions", bytes.NewReader(bodyBytes))
	if err != nil {
		return ChatResult{}, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+c.cfg.APIKey)

	start := time.Now()
	resp, err := c.httpClient.Do(httpReq)
	latencyMs := time.Since(start).Milliseconds()
	if err != nil {
		return ChatResult{}, fmt.Errorf("upstream request failed: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return ChatResult{}, fmt.Errorf("read upstream body: %w", err)
	}

	if resp.StatusCode == http.StatusTooManyRequests {
		return ChatResult{LatencyMs: latencyMs}, fmt.Errorf("%w: %s", ErrRateLimited, strings.TrimSpace(string(respBody)))
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return ChatResult{LatencyMs: latencyMs}, fmt.Errorf("upstream HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}

	var parsed struct {
		Model   string `json:"model"`
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
		Usage Usage `json:"usage"`
	}
	if err := json.Unmarshal(respBody, &parsed); err != nil {
		return ChatResult{}, fmt.Errorf("decode upstream response: %w", err)
	}

	content := ""
	if len(parsed.Choices) > 0 {
		content = parsed.Choices[0].Message.Content
	}
	usage := parsed.Usage
	if usage.TotalTokens == 0 {
		usage.TotalTokens = usage.PromptTokens + usage.CompletionTokens
	}
	return ChatResult{
		Model:     parsed.Model,
		Content:   content,
		Usage:     usage,
		LatencyMs: latencyMs,
		Mocked:    false,
	}, nil
}

// EstimatePromptTokens provides a fast pre-flight heuristic (~4 chars/token + message framing)
// when callers omit an explicit prompt_tokens count.
func EstimatePromptTokens(msgs []Message) int64 {
	var chars int64
	for _, m := range msgs {
		chars += int64(len(m.Content)) + 16
	}
	est := chars / 4
	if est < 16 {
		est = 16
	}
	return est
}
