package pgsink_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Charleschtsoi/token-ledger-gateway/internal/fefo"
	"github.com/Charleschtsoi/token-ledger-gateway/internal/pgsink"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

type mockStore struct {
	events []pgsink.LedgerEvent
	failOn string
}

func (m *mockStore) UpsertGrant(_ context.Context, _ fefo.Grant) error { return nil }

func (m *mockStore) ApplyEvent(_ context.Context, ev pgsink.LedgerEvent) error {
	if m.failOn != "" && ev.EventType == m.failOn {
		return errors.New("simulated postgres connection lost")
	}
	m.events = append(m.events, ev)
	return nil
}

func TestLedgerSinkCommitsAndAcksStreamEvents(t *testing.T) {
	ctx := context.Background()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()

	ledger := fefo.New(rdb)
	store := &mockStore{}
	worker := pgsink.NewWorker(rdb, store, "test-sink")
	if err := worker.EnsureGroup(ctx); err != nil {
		t.Fatal(err)
	}

	// Emit GRANT -> RESERVE -> SETTLE + RELEASE into fefo:ledger:stream
	_ = ledger.AddGrant(ctx, fefo.Grant{
		GrantID: "G1", TenantID: "hk_wealth", GrantType: "PROMO",
		Initial: 5000, EffectiveAtMs: 0, ExpiresAtMs: 90_000,
	})
	_, _ = ledger.Reserve(ctx, "hk_wealth", "req_sink_1", 3000, 60_000, 1000)
	_, _ = ledger.Settle(ctx, "hk_wealth", "req_sink_1", 2000, 2000)

	acked, err := worker.ProcessBatch(ctx, 20, 10*time.Millisecond)
	if err != nil {
		t.Fatalf("process batch err: %v", err)
	}
	if acked != 4 || len(store.events) != 4 {
		t.Fatalf("expected 4 ledger events committed (GRANT, RESERVE, SETTLE, RELEASE), got acked=%d events=%+v", acked, store.events)
	}
}

func TestLedgerSinkDoesNotAckOnPostgresFailure(t *testing.T) {
	ctx := context.Background()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()

	ledger := fefo.New(rdb)
	store := &mockStore{failOn: "RESERVE"}
	worker := pgsink.NewWorker(rdb, store, "test-sink")
	_ = worker.EnsureGroup(ctx)

	_ = ledger.AddGrant(ctx, fefo.Grant{
		GrantID: "G1", TenantID: "hk_wealth", GrantType: "PROMO",
		Initial: 5000, EffectiveAtMs: 0, ExpiresAtMs: 90_000,
	})
	_, _ = ledger.Reserve(ctx, "hk_wealth", "req_pg_fail", 1000, 60_000, 1000)

	acked, err := worker.ProcessBatch(ctx, 10, 10*time.Millisecond)
	if err == nil {
		t.Fatal("expected error when PostgreSQL ApplyEvent fails")
	}
	// GRANT succeeded (1), RESERVE failed and MUST remain un-ACKed in pending list!
	if acked != 1 {
		t.Fatalf("expected 1 acked before failure, got %d", acked)
	}
	pending, err := rdb.XPending(ctx, fefo.LedgerStreamKey, pgsink.ConsumerGroup).Result()
	if err != nil || pending.Count != 1 {
		t.Fatalf("expected 1 unacknowledged pending message in Redis stream, got count=%v err=%v", pending, err)
	}
}
