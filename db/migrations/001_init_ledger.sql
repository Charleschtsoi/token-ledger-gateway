-- Durable Financial Ledger Schema for token-ledger-gateway
-- Source of truth for FEFO credit grants and immutable compliance audit log.

CREATE TABLE IF NOT EXISTS credit_grants (
    grant_id          TEXT PRIMARY KEY,
    tenant_id         TEXT NOT NULL,
    grant_type        TEXT NOT NULL CHECK (grant_type IN ('PROMO', 'MONTHLY', 'ANNUAL', 'ADJUSTMENT')),
    initial_tokens    BIGINT NOT NULL CHECK (initial_tokens > 0),
    remaining_tokens  BIGINT NOT NULL CHECK (remaining_tokens >= 0),
    effective_at      TIMESTAMPTZ NOT NULL,
    expires_at        TIMESTAMPTZ NOT NULL,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (expires_at > effective_at)
);

-- Fast FEFO lookup and cold-start Redis hydration
CREATE INDEX IF NOT EXISTS idx_grants_fefo
    ON credit_grants (tenant_id, expires_at ASC, grant_id ASC)
    WHERE remaining_tokens > 0;

-- Immutable append-only audit log
CREATE TABLE IF NOT EXISTS ledger_entries (
    entry_id          BIGSERIAL PRIMARY KEY,
    request_id        TEXT NOT NULL,
    tenant_id         TEXT NOT NULL,
    grant_id          TEXT NOT NULL REFERENCES credit_grants(grant_id),
    event_type        TEXT NOT NULL CHECK (event_type IN ('GRANT', 'RESERVE', 'SETTLE', 'RELEASE', 'EXPIRE', 'OVERDRAFT')),
    delta_tokens      BIGINT NOT NULL,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Strict idempotency against stream redelivery
    UNIQUE (request_id, grant_id, event_type)
);

CREATE INDEX IF NOT EXISTS idx_ledger_tenant_time
    ON ledger_entries (tenant_id, created_at DESC);
