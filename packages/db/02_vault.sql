-- DoddleOS Vault Migration
-- Workspace Secrets Table for encrypted provider credentials
-- PostgreSQL 16+

-- ============================================================
-- Workspace Secrets (Vault)
-- ============================================================

-- Encrypted provider credentials per workspace
-- Uses AES-256-GCM with key derived from VAULT_MASTER_KEY_HEX
CREATE TABLE IF NOT EXISTS workspace_secrets (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  workspace_id UUID NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
  provider TEXT NOT NULL, -- e.g., 'openai', 'anthropic', 'sendgrid', 'aws', 'gcp'
  ciphertext_b64 TEXT NOT NULL, -- base64-encoded AES-256-GCM ciphertext
  iv_b64 TEXT NOT NULL, -- base64-encoded 96-bit IV/nonce
  auth_tag_b64 TEXT NOT NULL, -- base64-encoded GCM authentication tag
  key_version INT NOT NULL DEFAULT 1, -- key rotation version
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (workspace_id, provider)
);

CREATE INDEX IF NOT EXISTS idx_workspace_secrets_workspace_id ON workspace_secrets(workspace_id);

-- Trigger to auto-update updated_at
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_trigger
        WHERE tgname = 'update_workspace_secrets_updated_at'
    ) THEN
        CREATE TRIGGER update_workspace_secrets_updated_at
        BEFORE UPDATE ON workspace_secrets
        FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();
    END IF;
END $$;
