-- Cover Ops dashboard token efficiency stats queries (grouped by model over a created_at window)
-- with an index-only scan so PostgreSQL avoids fetching wide usage_logs heap pages.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_usage_logs_created_model_token_stats
    ON usage_logs (created_at, model)
    INCLUDE (output_tokens, duration_ms, first_token_ms);
