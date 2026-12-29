-- Migration: SLA and Auth Enhancements
-- Adds sla_warned_at to approvals for 75% TTL notification
-- Adds index on approvals for sweeper polling
-- Documents existing auth/RBAC columns on users and workspace_members

-- ============================================================
-- Approvals: Add sla_warned_at for 75% TTL notification
-- ============================================================

ALTER TABLE approvals ADD COLUMN IF NOT EXISTS sla_warned_at TIMESTAMPTZ;

-- Index for fast sweeper polling: find pending approvals nearing SLA
CREATE INDEX IF NOT EXISTS idx_approvals_status_sla_expires_at 
ON approvals (status, sla_expires_at)
WHERE status = 'pending' AND sla_expires_at IS NOT NULL;

-- ============================================================
-- Auth/RBAC Columns Documentation (Existing)
-- ============================================================
-- The following columns already exist and are not modified:
--
-- users table:
--   - role TEXT NOT NULL DEFAULT 'member'  -- 'owner', 'admin', 'member', 'viewer'
--   - org_id UUID REFERENCES orgs(id)
--   - email TEXT UNIQUE per org
--   - display_name, avatar_url
--
-- workspace_members table:
--   - workspace_id UUID REFERENCES workspaces(id)
--   - user_id UUID REFERENCES users(id)
--   - role TEXT NOT NULL DEFAULT 'member'  -- 'owner', 'admin', 'member', 'viewer'
--   - joined_at TIMESTAMPTZ NOT NULL DEFAULT now()
--   - PRIMARY KEY (workspace_id, user_id)
--
-- These columns provide the foundation for workspace-level RBAC.
-- The approvals.decide function already checks workspace_members.role IN ('owner', 'admin', 'approver').
-- No schema changes needed for auth/RBAC beyond documentation.

-- ============================================================
-- Update updated_at trigger for approvals (ensure it exists)
-- ============================================================
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_trigger 
        WHERE tgname = 'update_approvals_updated_at'
    ) THEN
        CREATE TRIGGER update_approvals_updated_at
        BEFORE UPDATE ON approvals
        FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();
    END IF;
END $$;