-- DoddleOS Core Database Schema
-- PostgreSQL 16+

-- Enable required extensions
CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- ============================================================
-- Canonical Enums
-- ============================================================

CREATE TYPE task_status AS ENUM (
  'pending',
  'ready',
  'running',
  'completed',
  'failed',
  'blocked',
  'cancelled'
);

CREATE TYPE dep_gate_type AS ENUM (
  'all_succeeded',
  'any_succeeded',
  'all_completed'
);

CREATE TYPE run_status AS ENUM (
  'queued',
  'claiming',
  'running',
  'paused_approval',
  'parked_approval',
  'completed',
  'failed',
  'cancelled'
);

CREATE TYPE mutation_tier AS ENUM (
  'M0',
  'M1',
  'M2',
  'M3'
);

CREATE TYPE tool_exec_status AS ENUM (
  'pending',
  'running',
  'completed',
  'failed',
  'rolled_back',
  'waiting_approval',
  'approved_ready'
);

CREATE TYPE approval_kind AS ENUM (
  'm3_action',
  'spend_cap',
  'policy_override'
);

CREATE TYPE approval_status AS ENUM (
  'pending',
  'approved',
  'rejected',
  'expired'
);

-- Helper function for updated_at triggers (must be defined before any trigger uses it)
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
  NEW.updated_at = now();
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- ============================================================
-- Core Tables
-- ============================================================

-- Organizations (top-level tenant)
CREATE TABLE orgs (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  name TEXT NOT NULL,
  slug TEXT NOT NULL UNIQUE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Users (auth handled externally, we store profile + RBAC)
CREATE TABLE users (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  org_id UUID NOT NULL REFERENCES orgs(id) ON DELETE CASCADE,
  email TEXT NOT NULL,
  display_name TEXT,
  avatar_url TEXT,
  role TEXT NOT NULL DEFAULT 'member', -- 'owner', 'admin', 'member', 'viewer'
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (org_id, email)
);

-- Workspaces (logical grouping within org)
CREATE TABLE workspaces (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  org_id UUID NOT NULL REFERENCES orgs(id) ON DELETE CASCADE,
  name TEXT NOT NULL,
  slug TEXT NOT NULL,
  description TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (org_id, slug)
);

-- Workspace Members (RBAC at workspace level)
CREATE TABLE workspace_members (
  workspace_id UUID NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
  user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
  role TEXT NOT NULL DEFAULT 'member', -- 'owner', 'admin', 'approver', 'member', 'viewer'
  joined_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (workspace_id, user_id)
);

-- Workspace Secrets (Vault) - encrypted provider credentials per workspace
CREATE TABLE workspace_secrets (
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

CREATE INDEX idx_workspace_secrets_workspace_id ON workspace_secrets(workspace_id);

-- Per-workspace MCP server configuration
CREATE TABLE IF NOT EXISTS workspace_mcp_servers (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  workspace_id UUID NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
  namespace TEXT NOT NULL,
  url TEXT NOT NULL,
  tier_overrides JSONB NOT NULL DEFAULT '{}'::jsonb,
  enabled BOOLEAN NOT NULL DEFAULT true,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (workspace_id, namespace)
);
CREATE INDEX IF NOT EXISTS idx_workspace_mcp_servers_workspace_id
  ON workspace_mcp_servers(workspace_id);

-- Trigger to auto-update updated_at
CREATE TRIGGER update_workspace_secrets_updated_at
  BEFORE UPDATE ON workspace_secrets
  FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- Blueprints (workflow definitions loaded from JSON manifests)
CREATE TABLE blueprints (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  workspace_id UUID NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
  key TEXT NOT NULL, -- e.g., 'marketing_campaign_launch'
  version TEXT NOT NULL DEFAULT '1.0.0',
  name TEXT NOT NULL,
  description TEXT,
  manifest JSONB NOT NULL, -- full workflow definition
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (workspace_id, key, version)
);

-- Projects (instantiated workflows)
CREATE TABLE projects (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  workspace_id UUID NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
  blueprint_id UUID NOT NULL REFERENCES blueprints(id) ON DELETE RESTRICT,
  name TEXT NOT NULL,
  description TEXT,
  status TEXT NOT NULL DEFAULT 'active', -- 'active', 'paused', 'completed', 'archived'
  seq BIGINT NOT NULL DEFAULT 0, -- gapless event sequence
  config JSONB NOT NULL DEFAULT '{}', -- project-specific config (budget caps, etc.)
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Project Events (append-only event log for gapless seq)
CREATE TABLE project_events (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  project_id UUID NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  seq BIGINT NOT NULL,
  event_type TEXT NOT NULL,
  payload JSONB NOT NULL DEFAULT '{}',
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (project_id, seq)
);

CREATE INDEX idx_project_events_project_id ON project_events(project_id);
CREATE INDEX idx_project_events_created_at ON project_events(created_at);

-- Pipelines (top-level DAG containers within a project)
CREATE TABLE pipelines (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  project_id UUID NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  key TEXT NOT NULL, -- e.g., 'main', 'rollout'
  name TEXT NOT NULL,
  description TEXT,
  status TEXT NOT NULL DEFAULT 'pending', -- 'pending', 'running', 'completed', 'failed'
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (project_id, key)
);

-- Tasks (nodes in the DAG)
CREATE TABLE tasks (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  pipeline_id UUID NOT NULL REFERENCES pipelines(id) ON DELETE CASCADE,
  key TEXT NOT NULL, -- stable key for dependencies
  name TEXT NOT NULL,
  description TEXT,
  tier mutation_tier NOT NULL DEFAULT 'M0',
  tool_spec JSONB, -- { tool: 'name', params: {...}, idempotency_key: '...' }
  status task_status NOT NULL DEFAULT 'pending',
  depends_on UUID[] DEFAULT '{}', -- array of task IDs this task depends on
  dep_gate dep_gate_type NOT NULL DEFAULT 'all_succeeded',
  max_retries INT NOT NULL DEFAULT 3,
  retry_count INT NOT NULL DEFAULT 0,
  started_at TIMESTAMPTZ,
  completed_at TIMESTAMPTZ,
  error TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (pipeline_id, key)
);

ALTER TABLE tasks ADD COLUMN IF NOT EXISTS output_artifact_ids UUID[] DEFAULT '{}';

CREATE INDEX idx_tasks_pipeline_id ON tasks(pipeline_id);
CREATE INDEX idx_tasks_status ON tasks(status);

-- Artifacts (versioned artifact storage)
CREATE TABLE artifacts (
  id UUID NOT NULL DEFAULT gen_random_uuid(),
  project_id UUID NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  task_id UUID REFERENCES tasks(id) ON DELETE SET NULL,
  artifact_type TEXT NOT NULL, -- e.g., 'report', 'document', 'model', 'dataset'
  storage_key TEXT NOT NULL, -- MinIO/S3 object key
  mime_type TEXT,
  size_bytes BIGINT NOT NULL,
  sha256_fingerprint TEXT NOT NULL, -- SHA-256 hex digest
  version INT NOT NULL DEFAULT 1,
  created_by UUID REFERENCES users(id) ON DELETE SET NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (id, version),
  UNIQUE (project_id, artifact_type, id, version)
);

CREATE INDEX idx_artifacts_project_id ON artifacts(project_id);
CREATE INDEX idx_artifacts_task_id ON artifacts(task_id);
CREATE INDEX idx_artifacts_sha256 ON artifacts(sha256_fingerprint);
CREATE INDEX idx_artifacts_id_version ON artifacts(id, version);

-- Task Dependencies (explicit edges for complex DAGs)
CREATE TABLE task_dependencies (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  task_id UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
  depends_on_task_id UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
  gate dep_gate_type NOT NULL DEFAULT 'all_succeeded',
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (task_id, depends_on_task_id)
);

-- Threads (conversation context per task/run)
CREATE TABLE threads (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  project_id UUID NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  task_id UUID REFERENCES tasks(id) ON DELETE SET NULL,
  run_id UUID, -- back-reference, FK added after runs table
  title TEXT,
  metadata JSONB NOT NULL DEFAULT '{}',
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_threads_project_id ON threads(project_id);
CREATE INDEX idx_threads_task_id ON threads(task_id);

-- Messages (individual messages in a thread)
CREATE TABLE messages (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  thread_id UUID NOT NULL REFERENCES threads(id) ON DELETE CASCADE,
  role TEXT NOT NULL, -- 'system', 'user', 'assistant', 'tool'
  content TEXT NOT NULL,
  tool_calls JSONB,
  tool_call_id TEXT,
  metadata JSONB NOT NULL DEFAULT '{}',
  token_count INT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_messages_thread_id ON messages(thread_id);

-- Thread Inbox (for human-in-the-loop notifications)
CREATE TABLE thread_inbox (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  thread_id UUID NOT NULL REFERENCES threads(id) ON DELETE CASCADE,
  user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
  kind TEXT NOT NULL, -- 'approval_request', 'mention', 'status_change'
  payload JSONB NOT NULL DEFAULT '{}',
  read_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_thread_inbox_user_id ON thread_inbox(user_id);
CREATE INDEX idx_thread_inbox_read_at ON thread_inbox(read_at);

-- Runs (step-based agent executions)
CREATE TABLE runs (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  project_id UUID NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  pipeline_id UUID NOT NULL REFERENCES pipelines(id) ON DELETE CASCADE,
  task_id UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
  thread_id UUID REFERENCES threads(id) ON DELETE SET NULL,
  worker_id TEXT,
  status run_status NOT NULL DEFAULT 'queued',
  current_step INT NOT NULL DEFAULT 0,
  total_steps INT NOT NULL DEFAULT 0,
  step_results JSONB NOT NULL DEFAULT '[]',
  lease_expires_at TIMESTAMPTZ,
  error TEXT,
  started_at TIMESTAMPTZ,
  completed_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_runs_project_id ON runs(project_id);
CREATE INDEX idx_runs_status ON runs(status);
CREATE INDEX idx_runs_lease_expires_at ON runs(lease_expires_at);

-- Add FK from threads to runs (circular reference resolved)
ALTER TABLE threads ADD CONSTRAINT fk_threads_run_id
  FOREIGN KEY (run_id) REFERENCES runs(id) ON DELETE SET NULL;

-- Tool Executions (individual tool calls with idempotency)
CREATE TABLE tool_executions (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  run_id UUID NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
  step_index INT NOT NULL,
  tool_name TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  tier mutation_tier NOT NULL,
  input JSONB NOT NULL DEFAULT '{}',
  output JSONB,
  status tool_exec_status NOT NULL DEFAULT 'pending',
  rollback_data JSONB, -- for M2 reversible writes
  started_at TIMESTAMPTZ,
  completed_at TIMESTAMPTZ,
  error TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (run_id, step_index, idempotency_key)
);

CREATE INDEX idx_tool_executions_run_id ON tool_executions(run_id);
CREATE INDEX idx_tool_executions_idempotency_key ON tool_executions(idempotency_key);

-- Approvals (human sign-off for M3 actions)
CREATE TABLE approvals (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  run_id UUID NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
  tool_execution_id UUID NOT NULL REFERENCES tool_executions(id) ON DELETE CASCADE,
  kind approval_kind NOT NULL DEFAULT 'm3_action',
  title TEXT NOT NULL,
  description TEXT,
  preview_hash TEXT NOT NULL, -- SHA-256 of the exact preview JSON
  preview_json JSONB NOT NULL, -- the exact preview payload
  requested_by UUID NOT NULL REFERENCES users(id) ON DELETE RESTRICT,
  decided_by UUID REFERENCES users(id) ON DELETE SET NULL,
  status approval_status NOT NULL DEFAULT 'pending',
  sla_expires_at TIMESTAMPTZ,
  sla_warned_at TIMESTAMPTZ, -- 75% TTL warning fired at (SLA sweeper)
  decided_at TIMESTAMPTZ,
  decision_reason TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_approvals_run_id ON approvals(run_id);
CREATE INDEX idx_approvals_status ON approvals(status);
CREATE INDEX idx_approvals_sla_expires_at ON approvals(sla_expires_at);

-- Partial index for fast SLA sweeper polling: pending approvals nearing expiry
CREATE INDEX IF NOT EXISTS idx_approvals_status_sla_expires_at
  ON approvals (status, sla_expires_at)
  WHERE status = 'pending' AND sla_expires_at IS NOT NULL;

-- Usage Ledger (dollar spend tracking)
CREATE TABLE usage_ledger (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  project_id UUID NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  run_id UUID REFERENCES runs(id) ON DELETE SET NULL,
  tool_execution_id UUID REFERENCES tool_executions(id) ON DELETE SET NULL,
  category TEXT NOT NULL, -- 'llm_tokens', 'api_calls', 'storage', 'compute'
  provider TEXT, -- 'openai', 'anthropic', 'sendgrid', etc.
  model TEXT, -- 'gpt-4o', 'claude-3-5-sonnet', etc.
  input_tokens BIGINT DEFAULT 0,
  output_tokens BIGINT DEFAULT 0,
  cost_usd NUMERIC(12, 6) NOT NULL DEFAULT 0,
  metadata JSONB NOT NULL DEFAULT '{}',
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_usage_ledger_project_id ON usage_ledger(project_id);
CREATE INDEX idx_usage_ledger_run_id ON usage_ledger(run_id);
CREATE INDEX idx_usage_ledger_created_at ON usage_ledger(created_at);

-- Audit Logs (immutable trail)
CREATE TABLE audit_logs (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  org_id UUID NOT NULL REFERENCES orgs(id) ON DELETE CASCADE,
  project_id UUID REFERENCES projects(id) ON DELETE SET NULL,
  user_id UUID REFERENCES users(id) ON DELETE SET NULL,
  action TEXT NOT NULL,
  resource_type TEXT NOT NULL,
  resource_id UUID,
  old_value JSONB,
  new_value JSONB,
  ip_address INET,
  user_agent TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_audit_logs_org_id ON audit_logs(org_id);
CREATE INDEX idx_audit_logs_project_id ON audit_logs(project_id);
CREATE INDEX idx_audit_logs_created_at ON audit_logs(created_at);

-- ============================================================
-- PL/pgSQL Functions
-- ============================================================

-- Append a project event with gapless sequence increment
CREATE OR REPLACE FUNCTION append_project_event(
  p_project_id UUID,
  p_event_type TEXT,
  p_payload JSONB DEFAULT '{}'
) RETURNS BIGINT AS $$
DECLARE
  v_seq BIGINT;
BEGIN
  LOOP
    -- Atomically increment seq and insert event
    UPDATE projects
    SET seq = seq + 1,
        updated_at = now()
    WHERE id = p_project_id
    RETURNING seq INTO v_seq;

    IF v_seq IS NOT NULL THEN
      INSERT INTO project_events (project_id, seq, event_type, payload)
      VALUES (p_project_id, v_seq, p_event_type, p_payload);
      RETURN v_seq;
    END IF;

    -- If project not found, raise exception
    IF NOT EXISTS (SELECT 1 FROM projects WHERE id = p_project_id) THEN
      RAISE EXCEPTION 'Project % not found', p_project_id;
    END IF;
  END LOOP;
END;
$$ LANGUAGE plpgsql VOLATILE;

-- Claim the next run for a worker with per-project concurrency limit
-- Uses pg_try_advisory_xact_lock for per-project mutex + FOR UPDATE SKIP LOCKED for queue
CREATE OR REPLACE FUNCTION claim_next_run(
  p_worker_id TEXT,
  p_lease_seconds INT DEFAULT 300,
  p_max_per_project INT DEFAULT 5
) RETURNS TABLE (
  run_id UUID,
  project_id UUID,
  pipeline_id UUID,
  task_id UUID,
  thread_id UUID,
  current_step INT,
  total_steps INT,
  step_results JSONB,
  status run_status,
  worker_id TEXT,
  lease_expires_at TIMESTAMPTZ
) AS $$
DECLARE
  v_run RECORD;
  v_lease_expires TIMESTAMPTZ := now() + (p_lease_seconds || ' seconds')::INTERVAL;
  v_active_count INT;
BEGIN
  -- Find the next queued OR approved parked_approval run ordered by creation time
  FOR v_run IN
    SELECT r.id, r.project_id, r.pipeline_id, r.task_id, r.thread_id,
           r.current_step, r.total_steps, r.step_results,
           r.status, r.worker_id, r.lease_expires_at
    FROM runs r
    WHERE r.status = 'queued'
       OR (r.status = 'parked_approval' AND EXISTS (
         SELECT 1 FROM approvals a WHERE a.run_id = r.id AND a.status = 'approved'
       ))
    ORDER BY r.created_at ASC
    FOR UPDATE SKIP LOCKED
  LOOP
    -- Reclaim expired leases for this project (crash recovery)
    UPDATE runs r_reclaim
    SET status = 'queued',
        worker_id = NULL,
        lease_expires_at = NULL,
        updated_at = now()
    WHERE r_reclaim.project_id = v_run.project_id
      AND r_reclaim.status IN ('claiming', 'running')
      AND r_reclaim.lease_expires_at IS NOT NULL
      AND r_reclaim.lease_expires_at < now();

    -- Check per-project concurrency using advisory lock
    -- Try to acquire advisory lock for this project
    IF pg_try_advisory_xact_lock(hashtext(v_run.project_id::text)) THEN
      -- Count active runs for this project (claimed/running/parked)
      SELECT COUNT(*) INTO v_active_count
      FROM runs r2
      WHERE r2.project_id = v_run.project_id
        AND r2.status IN ('claiming', 'running', 'parked_approval')
        AND (r2.lease_expires_at IS NULL OR r2.lease_expires_at > now());

      IF v_active_count < p_max_per_project THEN
        -- Claim this run
        UPDATE runs r3
        SET status = 'claiming',
            worker_id = p_worker_id,
            lease_expires_at = v_lease_expires,
            started_at = COALESCE(started_at, now()),
            updated_at = now()
        WHERE r3.id = v_run.id
        AND (r3.status = 'queued' OR (r3.status = 'parked_approval' AND EXISTS (
          SELECT 1 FROM approvals a WHERE a.run_id = r3.id AND a.status = 'approved'
        )))
        RETURNING r3.id, r3.project_id, r3.pipeline_id, r3.task_id, r3.thread_id,
                  r3.current_step, r3.total_steps, r3.step_results,
                  r3.status, r3.worker_id, r3.lease_expires_at
        INTO v_run;

        IF FOUND THEN
          RETURN QUERY SELECT v_run.id, v_run.project_id, v_run.pipeline_id,
                               v_run.task_id, v_run.thread_id,
                               v_run.current_step, v_run.total_steps, v_run.step_results,
                               v_run.status, v_run.worker_id, v_run.lease_expires_at;
          RETURN;
        END IF;
      END IF;
      -- If we get here, either concurrency limit reached or race condition
      -- Advisory lock released at end of transaction, try next run
    END IF;
  END LOOP;

  -- No run claimed
  RETURN;
END;
$$ LANGUAGE plpgsql VOLATILE;

-- ============================================================
-- Apply updated_at triggers
-- ============================================================
CREATE TRIGGER update_orgs_updated_at BEFORE UPDATE ON orgs
  FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_users_updated_at BEFORE UPDATE ON users
  FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_workspaces_updated_at BEFORE UPDATE ON workspaces
  FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_blueprints_updated_at BEFORE UPDATE ON blueprints
  FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_projects_updated_at BEFORE UPDATE ON projects
  FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_pipelines_updated_at BEFORE UPDATE ON pipelines
  FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_tasks_updated_at BEFORE UPDATE ON tasks
  FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_threads_updated_at BEFORE UPDATE ON threads
  FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_runs_updated_at BEFORE UPDATE ON runs
  FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_approvals_updated_at BEFORE UPDATE ON approvals
  FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_workspace_mcp_servers_updated_at
  BEFORE UPDATE ON workspace_mcp_servers
  FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();