package shaper

import (
	"context"
	"fmt"
	"sync"

	"github.com/Charleschtsoi/token-ledger-gateway/scripts/lua"
	"github.com/redis/go-redis/v9"
)

// Tier represents the internal Line of Business priority.
type Tier string

const (
	TierP0 Tier = "P0" // Wealth Advisory (Interactive Express)
	TierP1 Tier = "P1" // Retail Support (Interactive Standard)
	TierP2 Tier = "P2" // Compliance Back-Office (Async Batch)
)

// Config holds global pool limits for Control Plane A.
type Config struct {
	BucketKey      string
	TPSMax         int64 // Sustained tokens/sec (TPM_MAX / 60)
	BurstMax       int64 // Short sub-minute burst cap (e.g. 2s of TPSMax)
	MaxConcurrency int64 // Global in-flight request limit
	MaxInFlightTok int64 // Global KV-cache / prefill token limit
}

// DefaultConfig returns the Step 2 anchor numbers (1.2M TPM = 20k tok/s).
func DefaultConfig() Config {
	return Config{
		BucketKey:      "tpm:bucket",
		TPSMax:         20000,
		BurstMax:       40000,
		MaxConcurrency: 200,
		MaxInFlightTok: 400000,
	}
}

// AdmitResult captures the atomic admission decision.
type AdmitResult struct {
	Allowed         bool
	Reason          string
	RemainingTokens int64
}

// AIMDController dynamically adjusts P2's effective watermark based on P0 TTFT and 429s.
type AIMDController struct {
	mu          sync.Mutex
	maxPct      int
	currentPct  int
	cooldownSec int
}

func NewAIMDController(maxPct int) *AIMDController {
	return &AIMDController{maxPct: maxPct, currentPct: maxPct}
}

func (a *AIMDController) EffectivePct() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.currentPct
}

// Observe updates the P2 effective cap every tick using AIMD rules from Step 2.
func (a *AIMDController) Observe(p0TTFTP99Ms int, upstream429s int) int {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.cooldownSec > 0 {
		a.cooldownSec--
		return a.currentPct
	}
	if p0TTFTP99Ms >= 750 {
		// Circuit break P2 completely for 5 ticks
		a.currentPct = 0
		a.cooldownSec = 5
		return a.currentPct
	}
	if p0TTFTP99Ms >= 500 || upstream429s > 0 {
		// Multiplicative decrease
		a.currentPct = a.currentPct / 2
		return a.currentPct
	}
	// Additive increase when healthy
	a.currentPct += 5
	if a.currentPct > a.maxPct {
		a.currentPct = a.maxPct
	}
	return a.currentPct
}

// Shaper enforces sub-minute TPM pacing, priority watermarks, and concurrency caps.
type Shaper struct {
	rdb       redis.Cmdable
	cfg       Config
	admit     *redis.Script
	reconcile *redis.Script
	AIMD      *AIMDController
}

func New(rdb redis.Cmdable, cfg Config) *Shaper {
	return &Shaper{
		rdb:       rdb,
		cfg:       cfg,
		admit:     redis.NewScript(lua.TPMAdmit),
		reconcile: redis.NewScript(lua.TPMReconcile),
		AIMD:      NewAIMDController(70),
	}
}

// Admit atomically checks and reserves sub-minute TPM + concurrency capacity.
// Pass nowMs = 0 in production to use Redis TIME; pass explicit ms in deterministic tests.
func (s *Shaper) Admit(ctx context.Context, tier Tier, estTokens int64, nowMs int64) (AdmitResult, error) {
	res, err := s.admit.Run(ctx, s.rdb, []string{s.cfg.BucketKey},
		string(tier),
		estTokens,
		s.cfg.TPSMax,
		s.cfg.BurstMax,
		s.cfg.MaxConcurrency,
		s.cfg.MaxInFlightTok,
		s.AIMD.EffectivePct(),
		nowMs,
	).Slice()
	if err != nil {
		return AdmitResult{}, fmt.Errorf("tpm_admit lua: %w", err)
	}
	allowed := res[0].(int64) == 1
	reason := res[1].(string)
	remaining := res[2].(int64)
	return AdmitResult{Allowed: allowed, Reason: reason, RemainingTokens: remaining}, nil
}

// Reconcile releases in-flight concurrency and adjusts the token bucket for actual usage.
func (s *Shaper) Reconcile(ctx context.Context, tier Tier, estTokens, actualTokens int64) (int64, error) {
	res, err := s.reconcile.Run(ctx, s.rdb, []string{s.cfg.BucketKey},
		string(tier),
		estTokens,
		actualTokens,
		s.cfg.BurstMax,
	).Slice()
	if err != nil {
		return 0, fmt.Errorf("tpm_reconcile lua: %w", err)
	}
	return res[1].(int64), nil
}
