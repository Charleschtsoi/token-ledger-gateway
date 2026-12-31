package batch_test

import (
	"context"
	"testing"
	"time"

	"github.com/Charleschtsoi/token-ledger-gateway/internal/batch"
	"github.com/Charleschtsoi/token-ledger-gateway/internal/upstream"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func newTestQueue(t *testing.T) (*batch.Queue, *redis.Client) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	q := batch.NewQueue(rdb, "test-pacer")
	if err := q.EnsureGroup(context.Background()); err != nil {
		t.Fatalf("ensure group: %v", err)
	}
	return q, rdb
}

func TestDurableEnqueueDequeueAndCompletedStatus(t *testing.T) {
	ctx := context.Background()
	q, _ := newTestQueue(t)

	_, err := q.Enqueue(ctx, batch.Job{
		RequestID: "p2_001",
		TenantID:  "hk_compliance",
		Messages:  []upstream.Message{{Role: "user", Content: "Scan AML doc #1"}},
		MaxTokens: 200,
	})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	msgID, job, ok, err := q.Dequeue(ctx, 10*time.Millisecond)
	if err != nil || !ok || job.RequestID != "p2_001" {
		t.Fatalf("dequeue failed: ok=%v job=%+v err=%v", ok, job, err)
	}

	_ = q.MarkProcessing(ctx, job.RequestID, 1)
	if err := q.AckCompleted(ctx, msgID, job, "llama-3.1-8b-instant", "No AML flags found.", 142); err != nil {
		t.Fatalf("ack completed: %v", err)
	}

	st, found, err := q.GetStatus(ctx, "p2_001")
	if err != nil || !found || st.Status != batch.StatusCompleted || st.ActualTokens != 142 {
		t.Fatalf("unexpected job state: found=%v state=%+v err=%v", found, st, err)
	}
}

func TestRetryableUpstreamFailureRequeuesThenDLQ(t *testing.T) {
	ctx := context.Background()
	q, rdb := newTestQueue(t)

	_, err := q.Enqueue(ctx, batch.Job{
		RequestID:   "p2_retry_job",
		TenantID:    "hk_compliance",
		MaxAttempts: 3,
	})
	if err != nil {
		t.Fatal(err)
	}

	now := int64(10_000)

	// Attempt 1 fails with upstream 429 -> RETRYING
	msgID, job, ok, _ := q.Dequeue(ctx, 10*time.Millisecond)
	if !ok {
		t.Fatal("expected job on attempt 1")
	}
	status, err := q.RequeueOrDLQ(ctx, msgID, job, "upstream rate limited (HTTP 429)", true, false, now)
	if err != nil || status != batch.StatusRetrying {
		t.Fatalf("expected RETRYING after attempt 1, got %s err=%v", status, err)
	}

	// Attempt 2 fails -> still RETRYING
	msgID, job, ok, _ = q.Dequeue(ctx, 10*time.Millisecond)
	if !ok || job.Attempt != 1 || job.NotBeforeMs <= now {
		t.Fatalf("expected attempt=1 with backoff, got %+v", job)
	}
	status, _ = q.RequeueOrDLQ(ctx, msgID, job, "upstream 503", true, false, now+2000)
	if status != batch.StatusRetrying {
		t.Fatalf("expected RETRYING after attempt 2, got %s", status)
	}

	// Attempt 3 fails -> exhausted MaxAttempts(3) => FAILED + DLQ
	msgID, job, ok, _ = q.Dequeue(ctx, 10*time.Millisecond)
	if !ok || job.Attempt != 2 {
		t.Fatalf("expected attempt=2, got %+v", job)
	}
	status, _ = q.RequeueOrDLQ(ctx, msgID, job, "upstream 503 final", true, false, now+5000)
	if status != batch.StatusFailed {
		t.Fatalf("expected FAILED after exhausting retries, got %s", status)
	}

	// Verify job landed in DLQ and client sees FAILED + LastError
	dlqLen, _ := rdb.XLen(ctx, batch.DLQStreamKey).Result()
	if dlqLen != 1 {
		t.Fatalf("expected 1 entry in DLQ, got %d", dlqLen)
	}
	st, _, _ := q.GetStatus(ctx, "p2_retry_job")
	if st.Status != batch.StatusFailed || st.LastError != "upstream 503 final" {
		t.Fatalf("expected client-visible FAILED state, got %+v", st)
	}
}

func TestThrottleDeferralDoesNotBurnRetryAttempt(t *testing.T) {
	ctx := context.Background()
	q, _ := newTestQueue(t)

	_, _ = q.Enqueue(ctx, batch.Job{RequestID: "p2_defer", TenantID: "hk_compliance", MaxAttempts: 2})
	msgID, job, ok, _ := q.Dequeue(ctx, 10*time.Millisecond)
	if !ok {
		t.Fatal("expected job")
	}

	status, err := q.RequeueOrDLQ(ctx, msgID, job, "P2_WATERMARK_EXCEEDED", true, true, 1000)
	if err != nil || status != batch.StatusQueued {
		t.Fatalf("expected QUEUED on throttle deferral, got %s err=%v", status, err)
	}

	_, requeued, ok, _ := q.Dequeue(ctx, 10*time.Millisecond)
	if !ok || requeued.Attempt != 0 {
		t.Fatalf("expected Attempt=0 preserved on throttle deferral, got %+v", requeued)
	}
}

func TestNonRetryableInsufficientCreditsImmediateDLQ(t *testing.T) {
	ctx := context.Background()
	q, rdb := newTestQueue(t)

	_, _ = q.Enqueue(ctx, batch.Job{RequestID: "p2_nocredit", TenantID: "hk_compliance", MaxAttempts: 3})
	msgID, job, ok, _ := q.Dequeue(ctx, 10*time.Millisecond)
	if !ok {
		t.Fatal("expected job")
	}

	status, err := q.RequeueOrDLQ(ctx, msgID, job, "INSUFFICIENT_CREDITS", false, false, 1000)
	if err != nil || status != batch.StatusFailed {
		t.Fatalf("expected immediate FAILED on non-retryable error, got %s err=%v", status, err)
	}
	dlqLen, _ := rdb.XLen(ctx, batch.DLQStreamKey).Result()
	if dlqLen != 1 {
		t.Fatalf("expected 1 DLQ entry, got %d", dlqLen)
	}
}
