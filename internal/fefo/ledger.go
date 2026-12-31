package fefo

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/Charleschtsoi/token-ledger-gateway/scripts/lua"
	"github.com/redis/go-redis/v9"
)

const (
	ReaperDeadlinesKey = "fefo:reaper:deadlines"
	LedgerStreamKey    = "fefo:ledger:stream"
)

// Grant represents a tenant credit grant stored in Redis hot state.
type Grant struct {
	GrantID       string
	TenantID      string
	GrantType     string
	Initial       int64
	Remaining     int64
	Reserved      int64
	Settled       int64
	Expired       int64
	EffectiveAtMs int64
	ExpiresAtMs   int64
}

// Slice records how many tokens were reserved from a single grant.
type Slice struct {
	GrantID     string `json:"grant_id"`
	Amount      int64  `json:"amount"`
	ExpiresAtMs int64  `json:"expires_at_ms"`
}

// ReserveResult captures the outcome of an atomic FEFO reservation.
type ReserveResult struct {
	Allowed bool
	Status  string // RESERVED | IDEMPOTENT | INSUFFICIENT_CREDITS
	Slices  []Slice
}

// SettleEntry records settlement/refund/expiry per grant slice.
type SettleEntry struct {
	GrantID  string `json:"grant_id"`
	Settled  int64  `json:"settled"`
	Expired  int64  `json:"expired"`
	Refunded int64  `json:"refunded"`
}

// SettleResult captures the outcome of an atomic settlement.
type SettleResult struct {
	OK      bool
	Status  string // SETTLED | IDEMPOTENT | RESERVATION_NOT_FOUND
	Entries []SettleEntry
}

// Ledger manages Control Plane B (FEFO Credit Accounting) via atomic Redis Lua scripts.
type Ledger struct {
	rdb     redis.Cmdable
	reserve *redis.Script
	settle  *redis.Script
}

func New(rdb redis.Cmdable) *Ledger {
	return &Ledger{
		rdb:     rdb,
		reserve: redis.NewScript(lua.FEFOReserve),
		settle:  redis.NewScript(lua.FEFOSettle),
	}
}

func grantsZSetKey(tenantID string) string {
	return fmt.Sprintf("fefo:{%s}:grants", tenantID)
}

func grantHashKey(tenantID, grantID string) string {
	return fmt.Sprintf("fefo:{%s}:grant:%s", tenantID, grantID)
}

func resvHashKey(tenantID, requestID string) string {
	return fmt.Sprintf("fefo:{%s}:resv:%s", tenantID, requestID)
}

// AddGrant registers a credit grant in Redis ordered by expires_at_ms ASC.
func (l *Ledger) AddGrant(ctx context.Context, g Grant) error {
	pipe := l.rdb.Pipeline()
	pipe.HSet(ctx, grantHashKey(g.TenantID, g.GrantID), map[string]any{
		"grant_type":      g.GrantType,
		"initial":         g.Initial,
		"remaining":       g.Initial,
		"reserved":        0,
		"settled":         0,
		"expired":         0,
		"effective_at_ms": g.EffectiveAtMs,
		"expires_at_ms":   g.ExpiresAtMs,
	})
	pipe.ZAdd(ctx, grantsZSetKey(g.TenantID), redis.Z{
		Score:  float64(g.ExpiresAtMs),
		Member: g.GrantID,
	})
	pipe.XAdd(ctx, &redis.XAddArgs{
		Stream: LedgerStreamKey,
		Values: map[string]any{
			"request_id":   "GRANT:" + g.GrantID,
			"tenant_id":    g.TenantID,
			"grant_id":     g.GrantID,
			"event_type":   "GRANT",
			"delta_tokens": g.Initial,
		},
	})
	_, err := pipe.Exec(ctx)
	return err
}

// Reserve atomically reserves tokens in forward-FEFO order.
// Pass nowMs = 0 to use Redis TIME; pass explicit ms in deterministic tests.
func (l *Ledger) Reserve(ctx context.Context, tenantID, requestID string, amount, reaperTTLMs, nowMs int64) (ReserveResult, error) {
	keys := []string{
		grantsZSetKey(tenantID),
		resvHashKey(tenantID, requestID),
		ReaperDeadlinesKey,
		LedgerStreamKey,
	}
	res, err := l.reserve.Run(ctx, l.rdb, keys, tenantID, requestID, amount, reaperTTLMs, nowMs).Slice()
	if err != nil {
		return ReserveResult{}, fmt.Errorf("fefo_reserve lua: %w", err)
	}
	allowed := res[0].(int64) == 1
	status := res[1].(string)
	rawSlices, _ := res[2].(string)

	var slices []Slice
	if rawSlices != "" {
		if err := json.Unmarshal([]byte(rawSlices), &slices); err != nil {
			return ReserveResult{}, fmt.Errorf("unmarshal slices: %w", err)
		}
	}
	return ReserveResult{Allowed: allowed, Status: status, Slices: slices}, nil
}

// Settle atomically settles actual usage, refunding excess in reverse-FEFO order
// and lapsing any refund belonging to a grant that expired mid-flight.
func (l *Ledger) Settle(ctx context.Context, tenantID, requestID string, actualCost, nowMs int64) (SettleResult, error) {
	keys := []string{
		grantsZSetKey(tenantID),
		resvHashKey(tenantID, requestID),
		ReaperDeadlinesKey,
		LedgerStreamKey,
	}
	res, err := l.settle.Run(ctx, l.rdb, keys, tenantID, requestID, actualCost, nowMs).Slice()
	if err != nil {
		return SettleResult{}, fmt.Errorf("fefo_settle lua: %w", err)
	}
	ok := res[0].(int64) == 1
	status := res[1].(string)
	rawSummary, _ := res[2].(string)

	var entries []SettleEntry
	if rawSummary != "" && rawSummary != "{}" {
		if err := json.Unmarshal([]byte(rawSummary), &entries); err != nil {
			return SettleResult{}, fmt.Errorf("unmarshal settle summary: %w", err)
		}
	}
	return SettleResult{OK: ok, Status: status, Entries: entries}, nil
}

// ReapExpiredReservations cleans up leaked reservations from crashed gateway workers.
func (l *Ledger) ReapExpiredReservations(ctx context.Context, nowMs int64) (int, error) {
	expiredMembers, err := l.rdb.ZRangeByScore(ctx, ReaperDeadlinesKey, &redis.ZRangeBy{
		Min: "-inf",
		Max: strconv.FormatInt(nowMs, 10),
	}).Result()
	if err != nil {
		return 0, err
	}
	reaped := 0
	for _, member := range expiredMembers {
		parts := strings.SplitN(member, ":", 2)
		if len(parts) != 2 {
			continue
		}
		if _, err := l.Settle(ctx, parts[0], parts[1], 0, nowMs); err == nil {
			reaped++
		}
	}
	return reaped, nil
}

// GetGrant reads the current balances of a grant from Redis.
func (l *Ledger) GetGrant(ctx context.Context, tenantID, grantID string) (Grant, error) {
	m, err := l.rdb.HGetAll(ctx, grantHashKey(tenantID, grantID)).Result()
	if err != nil {
		return Grant{}, err
	}
	parse := func(k string) int64 {
		v, _ := strconv.ParseInt(m[k], 10, 64)
		return v
	}
	return Grant{
		GrantID:       grantID,
		TenantID:      tenantID,
		GrantType:     m["grant_type"],
		Initial:       parse("initial"),
		Remaining:     parse("remaining"),
		Reserved:      parse("reserved"),
		Settled:       parse("settled"),
		Expired:       parse("expired"),
		EffectiveAtMs: parse("effective_at_ms"),
		ExpiresAtMs:   parse("expires_at_ms"),
	}, nil
}

// VerifyZeroDrift asserts Initial == Remaining + Reserved + Settled + Expired for all tenant grants.
func (l *Ledger) VerifyZeroDrift(ctx context.Context, tenantID string) (int64, error) {
	gids, err := l.rdb.ZRange(ctx, grantsZSetKey(tenantID), 0, -1).Result()
	if err != nil {
		return 0, err
	}
	var drift int64
	for _, gid := range gids {
		g, err := l.GetGrant(ctx, tenantID, gid)
		if err != nil {
			return 0, err
		}
		drift += g.Initial - (g.Remaining + g.Reserved + g.Settled + g.Expired)
	}
	return drift, nil
}
