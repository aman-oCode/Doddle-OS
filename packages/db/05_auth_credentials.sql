-- Migration: Auth Credentials
-- Adds password_hash for local/email credential authentication.
-- Idempotent: safe to re-run on existing databases.

ALTER TABLE users ADD COLUMN IF NOT EXISTS password_hash TEXT;
