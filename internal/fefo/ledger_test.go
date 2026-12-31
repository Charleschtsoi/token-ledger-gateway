package fefo_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/Charleschtsoi/token-ledger-gateway/internal/fefo"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func newTestLedger(t *testing.T) (*fefo.Ledger, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return fefo.New(rdb), mr
}

func TestFEFOReserveAndReverseFEFORefund(t *testing.T) {
	ctx := context.Background()
	l, _ := newTestLedger(t)
	now := int64(1000)

	// G1 expires sooner (5000), G2 expires later (50000)
	if err := l.AddGrant(ctx, fefo.Grant{
		GrantID: "G1", TenantID: "hk_wealth", GrantType: "PROMO",
		Initial: 3000, EffectiveAtMs: 0, ExpiresAtMs: 5000,
	}); err != nil {
		t.Fatal(err)
	}
	if err := l.AddGrant(ctx, fefo.Grant{
		GrantID: "G2", TenantID: "hk_wealth", GrantType: "MONTHLY",
		Initial: 100000, EffectiveAtMs: 0, ExpiresAtMs: 50000,
	}); err != nil {
		t.Fatal(err)
	}

	// Reserve 5,000 => splits G1(3000) + G2(2000)
	resv, err := l.Reserve(ctx, "hk_wealth", "req_001", 5000, 180000, now)
	if err != nil || !resv.Allowed || len(resv.Slices) != 2 {
		t.Fatalf("expected 2 slices, got %+v err=%v", resv, err)
	}
	if resv.Slices[0].GrantID != "G1" || resv.Slices[0].Amount != 3000 ||
		resv.Slices[1].GrantID != "G2" || resv.Slices[1].Amount != 2000 {
		t.Fatalf("unexpected FEFO slices: %+v", resv.Slices)
	}

	// Settle actual=3,200 => 1,800 excess must refund to G2 FIRST (reverse-FEFO)!
	settle, err := l.Settle(ctx, "hk_wealth", "req_001", 3200, now+500)
	if err != nil || !settle.OK {
		t.Fatalf("settle failed: %+v err=%v", settle, err)
	}

	g1, _ := l.GetGrant(ctx, "hk_wealth", "G1")
	g2, _ := l.GetGrant(ctx, "hk_wealth", "G2")

	if g1.Settled != 3000 || g1.Remaining != 0 {
		t.Fatalf("expected G1 fully consumed (settled=3000, rem=0), got %+v", g1)
	}
	if g2.Settled != 200 || g2.Remaining != 99800 {
		t.Fatalf("expected G2 refunded 1800 (settled=200, rem=99800), got %+v", g2)
	}

	drift, err := l.VerifyZeroDrift(ctx, "hk_wealth")
	if err != nil || drift != 0 {
		t.Fatalf("expected zero drift, got drift=%d err=%v", drift, err)
	}
}

func TestMidFlightGrantExpirationLapsesUnusedRefund(t *testing.T) {
	ctx := context.Background()
	l, _ := newTestLedger(t)

	// G1 expires at t=2000
	if err := l.AddGrant(ctx, fefo.Grant{
		GrantID: "G1", TenantID: "hk_wealth", GrantType: "PROMO",
		Initial: 3000, EffectiveAtMs: 0, ExpiresAtMs: 2000,
	}); err != nil {
		t.Fatal(err)
	}

	// Reserve 3,000 before expiry (t=1500)
	resv, err := l.Reserve(ctx, "hk_wealth", "req_midflight", 3000, 180000, 1500)
	if err != nil || !resv.Allowed {
		t.Fatalf("reserve failed: %+v err=%v", resv, err)
	}

	// Stream finishes AFTER expiry (t=3000) using only 2,000 tokens
	settle, err := l.Settle(ctx, "hk_wealth", "req_midflight", 2000, 3000)
	if err != nil || !settle.OK {
		t.Fatalf("settle failed: %+v err=%v", settle, err)
	}

	g1, _ := l.GetGrant(ctx, "hk_wealth", "G1")
	if g1.Settled != 2000 || g1.Expired != 1000 || g1.Remaining != 0 {
		t.Fatalf("expected mid-flight expiry (settled=2000, expired=1000, rem=0), got %+v", g1)
	}

	drift, _ := l.VerifyZeroDrift(ctx, "hk_wealth")
	if drift != 0 {
		t.Fatalf("expected zero drift after mid-flight expiry, got %d", drift)
	}
}

func TestCrashRecoveryReservationReaper(t *testing.T) {
	ctx := context.Background()
	l, _ := newTestLedger(t)

	_ = l.AddGrant(ctx, fefo.Grant{
		GrantID: "G1", TenantID: "hk_retail", GrantType: "MONTHLY",
		Initial: 10000, EffectiveAtMs: 0, ExpiresAtMs: 900_000,
	})

	// Worker reserves 4,000 with 60s reaper TTL and then "crashes" (never calls Settle)
	resv, err := l.Reserve(ctx, "hk_retail", "req_crashed", 4000, 60_000, 1000)
	if err != nil || !resv.Allowed {
		t.Fatalf("reserve failed: %+v err=%v", resv, err)
	}

	// Reaper runs at t=70_000 (past deadline 61_000)
	reaped, err := l.ReapExpiredReservations(ctx, 70_000)
	if err != nil || reaped != 1 {
		t.Fatalf("expected 1 reaped reservation, got %d err=%v", reaped, err)
	}

	g1, _ := l.GetGrant(ctx, "hk_retail", "G1")
	if g1.Remaining != 10000 || g1.Reserved != 0 {
		t.Fatalf("expected crashed reservation refunded cleanly, got %+v", g1)
	}
}

func TestIdempotencyAndAtomicInsufficientAbort(t *testing.T) {
	ctx := context.Background()
	l, _ := newTestLedger(t)

	_ = l.AddGrant(ctx, fefo.Grant{
		GrantID: "G1", TenantID: "hk_corp", GrantType: "PROMO",
		Initial: 2000, EffectiveAtMs: 0, ExpiresAtMs: 50000,
	})

	// Over-budget request must abort atomically with zero partial deduction
	resv, err := l.Reserve(ctx, "hk_corp", "req_too_big", 5000, 60000, 1000)
	if err != nil || resv.Allowed || resv.Status != "INSUFFICIENT_CREDITS" {
		t.Fatalf("expected INSUFFICIENT_CREDITS, got %+v err=%v", resv, err)
	}
	g1, _ := l.GetGrant(ctx, "hk_corp", "G1")
	if g1.Remaining != 2000 {
		t.Fatalf("expected zero partial deduction, got remaining=%d", g1.Remaining)
	}

	// Duplicate Reserve & duplicate Settle are strictly idempotent
	r1, _ := l.Reserve(ctx, "hk_corp", "req_dup", 1000, 60000, 1000)
	r2, _ := l.Reserve(ctx, "hk_corp", "req_dup", 1000, 60000, 1000)
	if !r1.Allowed || r2.Status != "IDEMPOTENT" {
		t.Fatalf("expected idempotent reserve, got r1=%+v r2=%+v", r1, r2)
	}

	s1, _ := l.Settle(ctx, "hk_corp", "req_dup", 800, 1500)
	s2, _ := l.Settle(ctx, "hk_corp", "req_dup", 800, 1500)
	if !s1.OK || s2.Status != "IDEMPOTENT" {
		t.Fatalf("expected idempotent settle, got s1=%+v s2=%+v", s1, s2)
	}

	g1, _ = l.GetGrant(ctx, "hk_corp", "G1")
	if g1.Remaining != 1200 || g1.Settled != 800 {
		t.Fatalf("expected remaining=1200 settled=800 after idempotent replay, got %+v", g1)
	}
}

func TestConcurrentGoroutinesNoDoubleSpend(t *testing.T) {
	ctx := context.Background()
	l, _ := newTestLedger(t)

	_ = l.AddGrant(ctx, fefo.Grant{
		GrantID: "G1", TenantID: "hk_race", GrantType: "PROMO",
		Initial: 10000, EffectiveAtMs: 0, ExpiresAtMs: 50000,
	})

	// 20 concurrent requests each asking for 1,000 tokens => exactly 10 must succeed!
	var wg sync.WaitGroup
	var admitted int64
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			res, err := l.Reserve(ctx, "hk_race", fmt.Sprintf("race_%02d", idx), 1000, 60000, 1000)
			if err == nil && res.Allowed {
				atomic.AddInt64(&admitted, 1)
			}
		}(i)
	}
	wg.Wait()

	if admitted != 10 {
		t.Fatalf("expected exactly 10 admitted out of 20 concurrent requests, got %d", admitted)
	}
	drift, _ := l.VerifyZeroDrift(ctx, "hk_race")
	if drift != 0 {
		t.Fatalf("expected zero drift under concurrency, got %d", drift)
	}
}
