package shaper_test

import (
	"context"
	"testing"

	"github.com/Charleschtsoi/token-ledger-gateway/internal/shaper"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func newTestShaper(t *testing.T) (*shaper.Shaper, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return shaper.New(rdb, shaper.DefaultConfig()), mr
}

func TestP2BlockedAt70PercentWhileP0Admitted(t *testing.T) {
	ctx := context.Background()
	sh, _ := newTestShaper(t)
	now := int64(1_700_000_000_000)

	// BurstMax = 40,000; 70% watermark leaves 12,000 reserve => P2 can take up to 28,000.
	res, err := sh.Admit(ctx, shaper.TierP2, 28000, now)
	if err != nil || !res.Allowed {
		t.Fatalf("expected initial P2 up to 70%% to be admitted, got allowed=%v reason=%s err=%v", res.Allowed, res.Reason, err)
	}

	// Next P2 request must be deferred (above 70% watermark)
	res, err = sh.Admit(ctx, shaper.TierP2, 1000, now)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if res.Allowed || res.Reason != "P2_WATERMARK_EXCEEDED" {
		t.Fatalf("expected P2_WATERMARK_EXCEEDED, got allowed=%v reason=%s", res.Allowed, res.Reason)
	}

	// P0 Wealth Advisory must still be admitted immediately using the reserved 30% headroom!
	res, err = sh.Admit(ctx, shaper.TierP0, 8000, now)
	if err != nil || !res.Allowed {
		t.Fatalf("expected P0 to be admitted during P2 spike, got allowed=%v reason=%s err=%v", res.Allowed, res.Reason, err)
	}
}

func TestP1BlockedAt90PercentPreservingP0Headroom(t *testing.T) {
	ctx := context.Background()
	sh, _ := newTestShaper(t)
	now := int64(1_700_000_000_000)

	// Consume 36,000 (90% of 40,000 burst)
	res, err := sh.Admit(ctx, shaper.TierP1, 36000, now)
	if err != nil || !res.Allowed {
		t.Fatalf("expected P1 up to 90%% admitted, got allowed=%v reason=%s err=%v", res.Allowed, res.Reason, err)
	}

	// Next P1 must be shed to protect final 10% P0 emergency reserve
	res, err = sh.Admit(ctx, shaper.TierP1, 1000, now)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if res.Allowed || res.Reason != "P1_WATERMARK_EXCEEDED" {
		t.Fatalf("expected P1_WATERMARK_EXCEEDED, got allowed=%v reason=%s", res.Allowed, res.Reason)
	}

	// P0 can claim the final 4,000 emergency reserve
	res, err = sh.Admit(ctx, shaper.TierP0, 4000, now)
	if err != nil || !res.Allowed {
		t.Fatalf("expected P0 to claim emergency reserve, got allowed=%v reason=%s err=%v", res.Allowed, res.Reason, err)
	}
}

func TestAIMDCircuitBreakerOnHighP0TTFT(t *testing.T) {
	ctx := context.Background()
	sh, _ := newTestShaper(t)
	now := int64(1_700_000_000_000)

	// Warning latency (550ms) halves P2 cap: 70 -> 35
	if capPct := sh.AIMD.Observe(550, 0); capPct != 35 {
		t.Fatalf("expected AIMD cap 35, got %d", capPct)
	}

	// Critical latency (800ms) opens P2 circuit breaker: 35 -> 0
	if capPct := sh.AIMD.Observe(800, 0); capPct != 0 {
		t.Fatalf("expected AIMD circuit break to 0, got %d", capPct)
	}

	// Even on an empty pool, P2 is paused while circuit is open
	res, err := sh.Admit(ctx, shaper.TierP2, 1000, now)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if res.Allowed || res.Reason != "P2_CIRCUIT_OPEN" {
		t.Fatalf("expected P2_CIRCUIT_OPEN, got allowed=%v reason=%s", res.Allowed, res.Reason)
	}
}

func TestTwoPhaseReconcileRefundsUnusedTokens(t *testing.T) {
	ctx := context.Background()
	sh, _ := newTestShaper(t)
	now := int64(1_700_000_000_000)

	res, err := sh.Admit(ctx, shaper.TierP0, 10000, now)
	if err != nil || !res.Allowed || res.RemainingTokens != 30000 {
		t.Fatalf("expected 30000 remaining after 10k admit, got %+v err=%v", res, err)
	}

	// Actual usage was only 4,000 -> refund 6,000 back to bucket (30,000 + 6,000 = 36,000)
	rem, err := sh.Reconcile(ctx, shaper.TierP0, 10000, 4000)
	if err != nil {
		t.Fatalf("reconcile err: %v", err)
	}
	if rem != 36000 {
		t.Fatalf("expected 36000 after refunding 6000 unused tokens, got %d", rem)
	}
}
