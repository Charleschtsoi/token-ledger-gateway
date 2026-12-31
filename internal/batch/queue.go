package batch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/Charleschtsoi/token-ledger-gateway/internal/upstream"
	"github.com/redis/go-redis/v9"
)

const (
	StreamKey     = "p2:batch:queue"
	DLQStreamKey  = "p2:batch:dlq"
	ConsumerGroup = "p2-pacers"
	DefaultMaxTry = 3
)

// JobStatus represents the observable lifecycle of an async P2 compliance batch job.
type JobStatus string

const (
	StatusQueued     JobStatus = "QUEUED"
	StatusProcessing JobStatus = "PROCESSING"
	StatusRetrying   JobStatus = "RETRYING"
	StatusCompleted  JobStatus = "COMPLETED"
	StatusFailed     JobStatus = "FAILED"
)

// Job is a durable P2 batch inference request stored in Redis Streams.
type Job struct {
	RequestID    string             `json:"request_id"`
	TenantID     string             `json:"tenant_id"`
	Model        string             `json:"model,omitempty"`
	Messages     []upstream.Message `json:"messages"`
	PromptTokens int64              `json:"prompt_tokens,omitempty"`
	MaxTokens     int64              `json:"max_tokens,omitempty"`
	SimulateError string             `json:"simulate_error,omitempty"`
	Attempt       int                `json:"attempt"`
	MaxAttempts  int                `json:"max_attempts"`
	NotBeforeMs  int64              `json:"not_before_ms,omitempty"`
}

// JobState is persisted at p2:job:{request_id} so Compliance clients can poll status/results.
type JobState struct {
	RequestID    string    `json:"request_id"`
	TenantID     string    `json:"tenant_id"`
	Status       JobStatus `json:"status"`
	Attempt      int       `json:"attempt"`
	MaxAttempts  int       `json:"max_attempts"`
	Model        string    `json:"model,omitempty"`
	Content      string    `json:"content,omitempty"`
	ActualTokens int64     `json:"actual_tokens,omitempty"`
	LastError    string    `json:"last_error,omitempty"`
	UpdatedAtMs  int64     `json:"updated_at_ms"`
}

// Queue manages the durable Redis Stream for P2 batch jobs, retries, DLQ, and job status.
type Queue struct {
	rdb          redis.Cmdable
	consumerName string
}

func NewQueue(rdb redis.Cmdable, consumerName string) *Queue {
	if consumerName == "" {
		consumerName = "pacer-1"
	}
	return &Queue{rdb: rdb, consumerName: consumerName}
}

func jobKey(requestID string) string {
	return "p2:job:" + requestID
}

// EnsureGroup creates the Redis Stream consumer group if it does not already exist.
func (q *Queue) EnsureGroup(ctx context.Context) error {
	err := q.rdb.XGroupCreateMkStream(ctx, StreamKey, ConsumerGroup, "0").Err()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return fmt.Errorf("xgroup create: %w", err)
	}
	return nil
}

// Enqueue persists a P2 job durably into Redis Streams and initializes its observable status.
func (q *Queue) Enqueue(ctx context.Context, job Job) (string, error) {
	if job.MaxAttempts <= 0 {
		job.MaxAttempts = DefaultMaxTry
	}
	payload, err := json.Marshal(job)
	if err != nil {
		return "", err
	}

	pipe := q.rdb.Pipeline()
	xadd := pipe.XAdd(ctx, &redis.XAddArgs{
		Stream: StreamKey,
		Values: map[string]any{
			"request_id": job.RequestID,
			"payload":    string(payload),
		},
	})
	status := StatusQueued
	if job.Attempt > 0 {
		status = StatusRetrying
	}
	pipe.HSet(ctx, jobKey(job.RequestID), map[string]any{
		"request_id":    job.RequestID,
		"tenant_id":     job.TenantID,
		"status":        string(status),
		"attempt":       job.Attempt,
		"max_attempts":  job.MaxAttempts,
		"updated_at_ms": time.Now().UnixMilli(),
	})
	if _, err := pipe.Exec(ctx); err != nil {
		return "", err
	}
	return xadd.Val(), nil
}

// Dequeue reads up to 1 pending/new job from the Redis Stream consumer group.
// Returns (msgID, job, true, nil) if a job is available, or ("", Job{}, false, nil) if empty.
func (q *Queue) Dequeue(ctx context.Context, block time.Duration) (string, Job, bool, error) {
	streams, err := q.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    ConsumerGroup,
		Consumer: q.consumerName,
		Streams:  []string{StreamKey, ">"},
		Count:    1,
		Block:    block,
	}).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return "", Job{}, false, nil
		}
		return "", Job{}, false, err
	}
	if len(streams) == 0 || len(streams[0].Messages) == 0 {
		return "", Job{}, false, nil
	}
	msg := streams[0].Messages[0]
	raw, _ := msg.Values["payload"].(string)
	var job Job
	if err := json.Unmarshal([]byte(raw), &job); err != nil {
		_ = q.rdb.XAck(ctx, StreamKey, ConsumerGroup, msg.ID).Err()
		return "", Job{}, false, fmt.Errorf("decode job payload: %w", err)
	}
	return msg.ID, job, true, nil
}

// MarkProcessing updates the job status hash when a worker begins execution.
func (q *Queue) MarkProcessing(ctx context.Context, requestID string, attempt int) error {
	return q.rdb.HSet(ctx, jobKey(requestID), map[string]any{
		"status":        string(StatusProcessing),
		"attempt":       attempt,
		"updated_at_ms": time.Now().UnixMilli(),
	}).Err()
}

// AckCompleted acknowledges the stream message and records the final result for client polling.
func (q *Queue) AckCompleted(ctx context.Context, msgID string, job Job, model, content string, actualTokens int64) error {
	pipe := q.rdb.Pipeline()
	pipe.XAck(ctx, StreamKey, ConsumerGroup, msgID)
	pipe.HSet(ctx, jobKey(job.RequestID), map[string]any{
		"status":        string(StatusCompleted),
		"model":         model,
		"content":       content,
		"actual_tokens": actualTokens,
		"last_error":    "",
		"updated_at_ms": time.Now().UnixMilli(),
	})
	_, err := pipe.Exec(ctx)
	return err
}

// RequeueOrDLQ handles a failed or throttled P2 job:
// - If deferredForThrottle is true, it re-enqueues WITHOUT burning an attempt (polite backpressure).
// - If retryable and attempt < max_attempts, it re-enqueues with backoff and updates status to RETRYING.
// - Otherwise, it moves the job to p2:batch:dlq and marks status FAILED with last_error for the client.
func (q *Queue) RequeueOrDLQ(ctx context.Context, msgID string, job Job, reason string, retryable, deferredForThrottle bool, nowMs int64) (JobStatus, error) {
	if nowMs <= 0 {
		nowMs = time.Now().UnixMilli()
	}
	if job.MaxAttempts <= 0 {
		job.MaxAttempts = DefaultMaxTry
	}

	if deferredForThrottle {
		// Polite watermark deferral: keep attempt count unchanged and preserve any existing future backoff deadline
		if job.NotBeforeMs <= nowMs {
			job.NotBeforeMs = nowMs + 500
		}
		payload, _ := json.Marshal(job)
		pipe := q.rdb.Pipeline()
		pipe.XAck(ctx, StreamKey, ConsumerGroup, msgID)
		pipe.XAdd(ctx, &redis.XAddArgs{
			Stream: StreamKey,
			Values: map[string]any{"request_id": job.RequestID, "payload": string(payload)},
		})
		updates := map[string]any{
			"updated_at_ms": nowMs,
		}
		if reason != "backoff_pending" {
			updates["status"] = string(StatusQueued)
			updates["last_error"] = reason
		}
		pipe.HSet(ctx, jobKey(job.RequestID), updates)
		_, err := pipe.Exec(ctx)
		return StatusQueued, err
	}

	nextAttempt := job.Attempt + 1
	if retryable && nextAttempt < job.MaxAttempts {
		job.Attempt = nextAttempt
		// Exponential backoff: 1s, 2s, 4s...
		backoffMs := int64(1000) << (nextAttempt - 1)
		job.NotBeforeMs = nowMs + backoffMs
		payload, _ := json.Marshal(job)

		pipe := q.rdb.Pipeline()
		pipe.XAck(ctx, StreamKey, ConsumerGroup, msgID)
		pipe.XAdd(ctx, &redis.XAddArgs{
			Stream: StreamKey,
			Values: map[string]any{"request_id": job.RequestID, "payload": string(payload)},
		})
		pipe.HSet(ctx, jobKey(job.RequestID), map[string]any{
			"status":        string(StatusRetrying),
			"attempt":       nextAttempt,
			"last_error":    reason,
			"updated_at_ms": nowMs,
		})
		_, err := pipe.Exec(ctx)
		return StatusRetrying, err
	}

	// Exhausted retries or non-retryable (e.g., 402 Insufficient Credits) -> Dead-Letter Queue
	job.Attempt = nextAttempt
	payload, _ := json.Marshal(job)
	pipe := q.rdb.Pipeline()
	pipe.XAck(ctx, StreamKey, ConsumerGroup, msgID)
	pipe.XAdd(ctx, &redis.XAddArgs{
		Stream: DLQStreamKey,
		Values: map[string]any{
			"request_id": job.RequestID,
			"reason":     reason,
			"payload":    string(payload),
		},
	})
	pipe.HSet(ctx, jobKey(job.RequestID), map[string]any{
		"status":        string(StatusFailed),
		"attempt":       nextAttempt,
		"last_error":    reason,
		"updated_at_ms": nowMs,
	})
	_, err := pipe.Exec(ctx)
	return StatusFailed, err
}

// GetStatus returns the current observable state of a P2 batch job.
func (q *Queue) GetStatus(ctx context.Context, requestID string) (JobState, bool, error) {
	m, err := q.rdb.HGetAll(ctx, jobKey(requestID)).Result()
	if err != nil {
		return JobState{}, false, err
	}
	if len(m) == 0 {
		return JobState{}, false, nil
	}
	parseInt := func(k string) int64 {
		v, _ := strconv.ParseInt(m[k], 10, 64)
		return v
	}
	return JobState{
		RequestID:    m["request_id"],
		TenantID:     m["tenant_id"],
		Status:       JobStatus(m["status"]),
		Attempt:      int(parseInt("attempt")),
		MaxAttempts:  int(parseInt("max_attempts")),
		Model:        m["model"],
		Content:      m["content"],
		ActualTokens: parseInt("actual_tokens"),
		LastError:    m["last_error"],
		UpdatedAtMs:  parseInt("updated_at_ms"),
	}, true, nil
}

// Depth returns the current number of entries in the durable P2 stream.
func (q *Queue) Depth(ctx context.Context) int64 {
	n, err := q.rdb.XLen(ctx, StreamKey).Result()
	if err != nil {
		return 0
	}
	return n
}
