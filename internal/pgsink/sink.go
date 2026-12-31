package pgsink

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/Charleschtsoi/token-ledger-gateway/internal/fefo"
	_ "github.com/lib/pq"
	"github.com/redis/go-redis/v9"
)

const ConsumerGroup = "pg-ledger-sinks"

// LedgerEvent is a single immutable accounting event read from fefo:ledger:stream.
type LedgerEvent struct {
	RequestID   string
	TenantID    string
	GrantID     string
	EventType   string
	DeltaTokens int64
}

// Store abstracts durable PostgreSQL persistence for testability.
type Store interface {
	UpsertGrant(ctx context.Context, g fefo.Grant) error
	ApplyEvent(ctx context.Context, ev LedgerEvent) error
}

// PostgresStore persists FEFO grants and idempotent ledger_entries in PostgreSQL.
type PostgresStore struct {
	db *sql.DB
}

func OpenPostgres(ctx context.Context, dsn string) (*PostgresStore, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, fmt.Errorf("open postgres: %w", err)
	}
	db.SetMaxOpenConns(10)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(5 * time.Minute)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	return &PostgresStore{db: db}, nil
}

func (p *PostgresStore) Close() error {
	return p.db.Close()
}

// UpsertGrant inserts a new credit grant into PostgreSQL idempotently.
func (p *PostgresStore) UpsertGrant(ctx context.Context, g fefo.Grant) error {
	_, err := p.db.ExecContext(ctx, `
		INSERT INTO credit_grants (grant_id, tenant_id, grant_type, initial_tokens, remaining_tokens, effective_at, expires_at)
		VALUES ($1, $2, $3, $4, $5, to_timestamp($6 / 1000.0), to_timestamp($7 / 1000.0))
		ON CONFLICT (grant_id) DO NOTHING
	`, g.GrantID, g.TenantID, g.GrantType, g.Initial, g.Initial, g.EffectiveAtMs, g.ExpiresAtMs)
	return err
}

// ApplyEvent inserts an idempotent ledger_entries row and updates credit_grants.remaining_tokens
// atomically inside a single PostgreSQL transaction.
func (p *PostgresStore) ApplyEvent(ctx context.Context, ev LedgerEvent) error {
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	res, err := tx.ExecContext(ctx, `
		INSERT INTO ledger_entries (request_id, tenant_id, grant_id, event_type, delta_tokens)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (request_id, grant_id, event_type) DO NOTHING
	`, ev.RequestID, ev.TenantID, ev.GrantID, ev.EventType, ev.DeltaTokens)
	if err != nil {
		return err
	}

	rows, _ := res.RowsAffected()
	// Only mutate remaining_tokens if this event was newly inserted (strict idempotency!)
	// GRANT initializes remaining_tokens via UpsertGrant; RESERVE/RELEASE/EXPIRE/SETTLE adjust remaining_tokens.
	if rows > 0 && ev.EventType != "GRANT" && ev.DeltaTokens != 0 {
		_, err = tx.ExecContext(ctx, `
			UPDATE credit_grants
			SET remaining_tokens = GREATEST(0, remaining_tokens + $1)
			WHERE grant_id = $2
		`, ev.DeltaTokens, ev.GrantID)
		if err != nil {
			return err
		}
	}

	return tx.Commit()
}

// Worker consumes fefo:ledger:stream via a Redis Consumer Group and commits to Store.
// Messages are ACKed ONLY after Store.ApplyEvent succeeds.
type Worker struct {
	rdb          redis.Cmdable
	store        Store
	consumerName string
}

func NewWorker(rdb redis.Cmdable, store Store, consumerName string) *Worker {
	if consumerName == "" {
		consumerName = "sink-1"
	}
	return &Worker{rdb: rdb, store: store, consumerName: consumerName}
}

func (w *Worker) EnsureGroup(ctx context.Context) error {
	err := w.rdb.XGroupCreateMkStream(ctx, fefo.LedgerStreamKey, ConsumerGroup, "0").Err()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return fmt.Errorf("xgroup create ledger sink: %w", err)
	}
	return nil
}

// ProcessBatch reads up to count events from fefo:ledger:stream, persists each to Store,
// and ACKs only those that succeed. Returns number of persisted & ACKed events.
func (w *Worker) ProcessBatch(ctx context.Context, count int64, block time.Duration) (int, error) {
	streams, err := w.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    ConsumerGroup,
		Consumer: w.consumerName,
		Streams:  []string{fefo.LedgerStreamKey, ">"},
		Count:    count,
		Block:    block,
	}).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return 0, nil
		}
		return 0, err
	}

	acked := 0
	for _, st := range streams {
		for _, msg := range st.Messages {
			ev, err := parseEvent(msg.Values)
			if err != nil {
				// Malformed entry: ACK to avoid poison-pill loop
				_ = w.rdb.XAck(ctx, fefo.LedgerStreamKey, ConsumerGroup, msg.ID).Err()
				continue
			}
			// Skip OVERDRAFT synthetic grant_id if not a real FK row in credit_grants
			if ev.GrantID == "OVERDRAFT" {
				_ = w.rdb.XAck(ctx, fefo.LedgerStreamKey, ConsumerGroup, msg.ID).Err()
				acked++
				continue
			}
			if err := w.store.ApplyEvent(ctx, ev); err != nil {
				// Do NOT ACK — keep pending in Redis Consumer Group for retry!
				return acked, fmt.Errorf("apply ledger event %s: %w", msg.ID, err)
			}
			if err := w.rdb.XAck(ctx, fefo.LedgerStreamKey, ConsumerGroup, msg.ID).Err(); err != nil {
				return acked, err
			}
			acked++
		}
	}
	return acked, nil
}

func parseEvent(vals map[string]any) (LedgerEvent, error) {
	str := func(k string) string {
		v, _ := vals[k].(string)
		return v
	}
	delta, err := strconv.ParseInt(str("delta_tokens"), 10, 64)
	if err != nil {
		return LedgerEvent{}, fmt.Errorf("invalid delta_tokens: %w", err)
	}
	return LedgerEvent{
		RequestID:   str("request_id"),
		TenantID:    str("tenant_id"),
		GrantID:     str("grant_id"),
		EventType:   str("event_type"),
		DeltaTokens: delta,
	}, nil
}
