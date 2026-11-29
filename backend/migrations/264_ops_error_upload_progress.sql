-- Capture encoded request body bytes at a local upload timeout.
-- Historical events have no sample. A streamed body may have no declared length.
ALTER TABLE ops_error_logs
    ADD COLUMN IF NOT EXISTS upload_bytes_read BIGINT,
    ADD COLUMN IF NOT EXISTS upload_content_length BIGINT;
