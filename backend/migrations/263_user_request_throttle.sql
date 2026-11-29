ALTER TABLE users
    ADD COLUMN IF NOT EXISTS request_upload_mbps integer NOT NULL DEFAULT 2 CHECK (request_upload_mbps > 0),
    ADD COLUMN IF NOT EXISTS user_upload_mbps integer NOT NULL DEFAULT 2 CHECK (user_upload_mbps > 0);
