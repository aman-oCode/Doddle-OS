export * from './realtime.js';

export type MutationTier = 'M0' | 'M1' | 'M2' | 'M3';

export type TaskStatus = 'pending' | 'ready' | 'running' | 'completed' | 'failed' | 'blocked' | 'cancelled';

export type DepGateType = 'all_succeeded' | 'any_succeeded' | 'all_completed';

export type RunStatus = 'queued' | 'claiming' | 'running' | 'paused_approval' | 'parked_approval' | 'completed' | 'failed' | 'cancelled';

export type ToolExecStatus = 'pending' | 'running' | 'completed' | 'failed' | 'rolled_back' | 'waiting_approval' | 'approved_ready';

export type ApprovalKind = 'm3_action' | 'spend_cap' | 'policy_override';

export type ApprovalStatus = 'pending' | 'approved' | 'rejected' | 'expired';

export interface TaskDto {
  id: string;
  pipeline_id: string;
  key: string;
  name: string;
  description: string | null;
  tier: MutationTier;
  tool_spec: ToolSpec | null;
  status: TaskStatus;
  depends_on: string[];
  dep_gate: DepGateType;
  max_retries: number;
  retry_count: number;
  started_at: string | null;
  completed_at: string | null;
  error: string | null;
  created_at: string;
  updated_at: string;
}

export interface ToolSpec {
  tool: string;
  params: Record<string, unknown>;
  idempotency_key: string;
}

export interface RunDto {
  id: string;
  project_id: string;
  pipeline_id: string;
  task_id: string;
  thread_id: string | null;
  worker_id: string | null;
  status: RunStatus;
  current_step: number;
  total_steps: number;
  step_results: StepResult[];
  lease_expires_at: string | null;
  error: string | null;
  started_at: string | null;
  completed_at: string | null;
  created_at: string;
  updated_at: string;
}

export interface StepResult {
  step_index: number;
  tool_calls: ToolCall[];
  assistant_message: string | null;
  completed_at: string;
}

export interface ToolCall {
  id: string;
  tool_name: string;
  arguments: Record<string, unknown>;
  idempotency_key: string;
  tier: MutationTier;
}

export interface ToolExecutionDto {
  id: string;
  run_id: string;
  step_index: number;
  tool_name: string;
  idempotency_key: string;
  tier: MutationTier;
  input: Record<string, unknown>;
  output: Record<string, unknown> | null;
  status: ToolExecStatus;
  rollback_data: Record<string, unknown> | null;
  started_at: string | null;
  completed_at: string | null;
  error: string | null;
  created_at: string;
}

export interface ApprovalDto {
  id: string;
  run_id: string;
  tool_execution_id: string;
  kind: ApprovalKind;
  title: string;
  description: string | null;
  preview_hash: string;
  preview_json: Record<string, unknown>;
  requested_by: string;
  decided_by: string | null;
  status: ApprovalStatus;
  sla_expires_at: string | null;
  decided_at: string | null;
  decision_reason: string | null;
  created_at: string;
  updated_at: string;
}

export interface DemoStateDto {
  run: RunDto;
  current_tool_execution: ToolExecutionDto | null;
  pending_approval: ApprovalDto | null;
  step_results: StepResult[];
}

export interface UsageLedgerDto {
  id: string;
  project_id: string;
  run_id: string | null;
  tool_execution_id: string | null;
  category: string;
  provider: string | null;
  model: string | null;
  input_tokens: number;
  output_tokens: number;
  cost_usd: string;
  metadata: Record<string, unknown>;
  created_at: string;
}

export interface AuditLogDto {
  id: string;
  org_id: string;
  project_id: string | null;
  user_id: string | null;
  action: string;
  resource_type: string;
  resource_id: string | null;
  old_value: Record<string, unknown> | null;
  new_value: Record<string, unknown> | null;
  ip_address: string | null;
  user_agent: string | null;
  created_at: string;
}

export interface ProjectEventDto {
  id: string;
  project_id: string;
  seq: number;
  event_type: string;
  payload: Record<string, unknown>;
  created_at: string;
}

export interface BlueprintTaskDto {
  key: string;
  name: string;
  description: string;
  role: string;
  tier: MutationTier;
  tool: string;
  params_schema: Record<string, unknown>;
  depends_on: string[];
  dep_gate: string;
}

export interface BlueprintManifestDto {
  vertical_slug: string;
  name: string;
  version: string;
  description: string;
  roles: Array<{ key: string; name: string; description: string; tools: string[] }>;
  tasks: BlueprintTaskDto[];
  task_dependencies: Array<{ task_key: string; depends_on_task_key: string; gate: string }>;
  default_config: Record<string, unknown>;
}

// --- Blueprint manifest validation (strict, zero-dependency) ---

export interface BlueprintValidationResult {
  valid: boolean;
  errors: string[];
  manifest?: BlueprintManifestDto;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isNonEmptyString(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0;
}

function isDepGateValue(value: unknown): value is DepGateType {
  return value === 'all_succeeded' || value === 'any_succeeded' || value === 'all_completed';
}

function isMutationTierValue(value: unknown): value is MutationTier {
  return value === 'M0' || value === 'M1' || value === 'M2' || value === 'M3';
}

function isStringArray(value: unknown): value is string[] {
  return Array.isArray(value) && value.every((v) => typeof v === 'string');
}

export function isValidBlueprintKey(key: unknown): key is string {
  return typeof key === 'string' && /^[a-z0-9][a-z0-9_-]{1,63}$/.test(key);
}

export function validateBlueprintManifest(manifest: unknown): BlueprintValidationResult {
  const errors: string[] = [];

  if (!isRecord(manifest)) {
    return { valid: false, errors: ['Blueprint manifest must be an object'] };
  }

  // Required top-level fields
  for (const field of ['vertical_slug', 'name', 'version', 'description'] as const) {
    if (!isNonEmptyString(manifest[field])) {
      errors.push(`Missing or invalid required string field: ${field}`);
    }
  }
  if (!Array.isArray(manifest.roles)) errors.push('roles must be an array');
  if (!Array.isArray(manifest.tasks)) errors.push('tasks must be an array');
  if (!Array.isArray(manifest.task_dependencies)) errors.push('task_dependencies must be an array');
  if (!isRecord(manifest.default_config)) errors.push('default_config must be an object');

  // Collect known task keys and role keys (for cross-reference checks)
  const taskKeys = new Set<string>();
  if (Array.isArray(manifest.tasks)) {
    for (const t of manifest.tasks) {
      if (isRecord(t) && isNonEmptyString(t.key)) {
        if (taskKeys.has(t.key)) {
          errors.push(`Duplicate task key: ${t.key}`);
        } else {
          taskKeys.add(t.key);
        }
      }
    }
  }
  const roleKeys = new Set<string>();
  if (Array.isArray(manifest.roles)) {
    for (const r of manifest.roles) {
      if (isRecord(r) && isNonEmptyString(r.key)) {
        if (roleKeys.has(r.key)) {
          errors.push(`Duplicate role key: ${r.key}`);
        } else {
          roleKeys.add(r.key);
        }
      }
    }
  }

  // Validate roles
  if (Array.isArray(manifest.roles)) {
    for (let i = 0; i < manifest.roles.length; i++) {
      const r = manifest.roles[i];
      if (!isRecord(r)) {
        errors.push(`roles[${i}] must be an object`);
        continue;
      }
      if (!isNonEmptyString(r.key)) errors.push(`roles[${i}].key must be a non-empty string`);
      if (!isNonEmptyString(r.name)) errors.push(`roles[${i}].name must be a non-empty string`);
      if (typeof r.description !== 'string') errors.push(`roles[${i}].description must be a string`);
      if (!Array.isArray(r.tools) || !r.tools.every((t) => typeof t === 'string')) {
        errors.push(`roles[${i}].tools must be an array of strings`);
      }
    }
  }

  // Validate tasks
  if (Array.isArray(manifest.tasks)) {
    for (let i = 0; i < manifest.tasks.length; i++) {
      const t = manifest.tasks[i];
      if (!isRecord(t)) {
        errors.push(`tasks[${i}] must be an object`);
        continue;
      }
      if (!isNonEmptyString(t.key)) errors.push(`tasks[${i}].key must be a non-empty string`);
      if (!isNonEmptyString(t.name)) errors.push(`tasks[${i}].name must be a non-empty string`);
      if (typeof t.description !== 'string') errors.push(`tasks[${i}].description must be a string`);
      if (!isNonEmptyString(t.role)) {
        errors.push(`tasks[${i}].role must be a non-empty string`);
      } else if (!roleKeys.has(t.role)) {
        errors.push(`Task '${t.key}' references unknown role '${t.role}'`);
      }
      if (!isMutationTierValue(t.tier)) errors.push(`tasks[${i}].tier must be one of 'M0', 'M1', 'M2', 'M3'`);
      if (!isNonEmptyString(t.tool)) errors.push(`tasks[${i}].tool must be a non-empty string`);
      if (!isRecord(t.params_schema)) errors.push(`tasks[${i}].params_schema must be an object`);
      if (!isStringArray(t.depends_on)) {
        errors.push(`tasks[${i}].depends_on must be an array of strings`);
      } else {
        for (const dep of t.depends_on) {
          if (!taskKeys.has(dep)) errors.push(`Task '${t.key}' depends on unknown task key '${dep}'`);
          if (dep === t.key) errors.push(`Task '${t.key}' must not depend on itself`);
        }
      }
      if (!isDepGateValue(t.dep_gate)) errors.push(`tasks[${i}].dep_gate must be one of 'all_succeeded', 'any_succeeded', 'all_completed'`);
    }
  }

  // Validate task_dependencies against known task keys
  if (Array.isArray(manifest.task_dependencies)) {
    for (let i = 0; i < manifest.task_dependencies.length; i++) {
      const td = manifest.task_dependencies[i];
      if (!isRecord(td)) {
        errors.push(`task_dependencies[${i}] must be an object`);
        continue;
      }
      if (!isNonEmptyString(td.task_key)) {
        errors.push(`task_dependencies[${i}].task_key must be a non-empty string`);
      } else if (!taskKeys.has(td.task_key)) {
        errors.push(`task_dependencies[${i}].task_key '${td.task_key}' does not match any task key`);
      }
      if (!isNonEmptyString(td.depends_on_task_key)) {
        errors.push(`task_dependencies[${i}].depends_on_task_key must be a non-empty string`);
      } else if (!taskKeys.has(td.depends_on_task_key)) {
        errors.push(`task_dependencies[${i}].depends_on_task_key '${td.depends_on_task_key}' does not match any task key`);
      }
      if (!isDepGateValue(td.gate)) {
        errors.push(`task_dependencies[${i}].gate must be one of 'all_succeeded', 'any_succeeded', 'all_completed'`);
      }
      if (isNonEmptyString(td.task_key) && isNonEmptyString(td.depends_on_task_key)
          && td.task_key === td.depends_on_task_key) {
        errors.push(`task_dependencies[${i}]: task '${td.task_key}' must not depend on itself`);
      }
    }
  }

  // Cycle detection across all dependency edges (tasks[].depends_on + task_dependencies)
  const adjacency = new Map<string, string[]>();
  const addEdge = (from: string, to: string) => {
    const targets = adjacency.get(from);
    if (targets) targets.push(to);
    else adjacency.set(from, [to]);
  };
  if (Array.isArray(manifest.tasks)) {
    for (const t of manifest.tasks) {
      if (isRecord(t) && isNonEmptyString(t.key) && isStringArray(t.depends_on)) {
        for (const dep of t.depends_on) {
          if (taskKeys.has(dep)) addEdge(t.key, dep);
        }
      }
    }
  }
  if (Array.isArray(manifest.task_dependencies)) {
    for (const td of manifest.task_dependencies) {
      if (isRecord(td) && isNonEmptyString(td.task_key) && isNonEmptyString(td.depends_on_task_key)
          && taskKeys.has(td.task_key) && taskKeys.has(td.depends_on_task_key)) {
        addEdge(td.task_key, td.depends_on_task_key);
      }
    }
  }

  const UNVISITED = 0, VISITING = 1, DONE = 2;
  const state = new Map<string, number>();
  const findCycle = (node: string, path: string[]): string[] | null => {
    state.set(node, VISITING);
    path.push(node);
    for (const next of adjacency.get(node) || []) {
      const nextState = state.get(next) ?? UNVISITED;
      if (nextState === VISITING) {
        const cycleStart = path.indexOf(next);
        return path.slice(cycleStart).concat(next);
      }
      if (nextState === UNVISITED) {
        const cycle = findCycle(next, path);
        if (cycle) return cycle;
      }
    }
    path.pop();
    state.set(node, DONE);
    return null;
  };
  for (const node of adjacency.keys()) {
    if ((state.get(node) ?? UNVISITED) === UNVISITED) {
      const cycle = findCycle(node, []);
      if (cycle) {
        errors.push(`Dependency cycle detected: ${cycle.join(' -> ')}`);
        break;
      }
    }
  }

  if (errors.length > 0) {
    return { valid: false, errors };
  }
  return { valid: true, errors: [], manifest: manifest as unknown as BlueprintManifestDto };
}

// --- Blueprint Manifest for "AI Visibility Audit" ---
export const AI_VISIBILITY_AUDIT_BLUEPRINT: BlueprintManifestDto = {
  vertical_slug: 'marketing',
  name: 'AI Visibility Audit',
  version: '1.0.0',
  description: 'Automated AI visibility audit with client report delivery',
  roles: [
    { key: 'geo_collector', name: 'GEO Collector', description: 'Collects domain audit data from AI platforms', tools: ['m0_domain_audit'] },
    { key: 'geo_strategist', name: 'GEO Strategist', description: 'Analyzes data and creates strategy', tools: [] },
    { key: 'client_dispatcher', name: 'Client Dispatcher', description: 'Sends reports to clients', tools: ['m3_send_client_report'] }
  ],
  tasks: [
    {
      key: 'collect_geo_data',
      name: 'Collect GEO Data',
      description: 'Fetch domain visibility metrics from AI platforms',
      role: 'geo_collector',
      tier: 'M0',
      tool: 'm0_domain_audit',
      params_schema: { 
        type: 'OBJECT',
        properties: { 
          domain: { type: 'STRING', description: 'Domain to audit' } 
        },
        required: ['domain']
      },
      depends_on: [],
      dep_gate: 'all_succeeded'
    },
    {
      key: 'dispatch_client_report',
      name: 'Dispatch Client Report',
      description: 'Send audit report to client via email',
      role: 'client_dispatcher',
      tier: 'M3',
      tool: 'm3_send_client_report',
      params_schema: { 
        type: 'OBJECT',
        properties: { 
          to: { type: 'STRING', description: 'Client email' },
          subject: { type: 'STRING', description: 'Email subject' },
          reportSummary: { type: 'STRING', description: 'Report summary' }
        },
        required: ['to', 'subject', 'reportSummary']
      },
      depends_on: ['collect_geo_data'],
      dep_gate: 'all_succeeded'
    }
  ],
  task_dependencies: [
    { task_key: 'dispatch_client_report', depends_on_task_key: 'collect_geo_data', gate: 'all_succeeded' }
  ],
  default_config: { budget_cap_usd: '10', budget_cap_cents: 1000 }
};

// --- Blueprint Manifest for "Sales Outbound Campaign" ---
export const SALES_OUTBOUND_CAMPAIGN_BLUEPRINT: BlueprintManifestDto = {
  vertical_slug: 'sales',
  name: 'Sales Outbound Campaign',
  version: '1.0.0',
  description: 'Automated sales outbound campaign with lead enrichment, outreach drafting, and email sending',
  roles: [
    { key: 'lead_researcher', name: 'Lead Researcher', description: 'Enriches target prospect data', tools: ['m0_lead_enrichment'] },
    { key: 'outreach_writer', name: 'Outreach Writer', description: 'Drafts personalized email sequences', tools: ['m1_draft_outreach'] },
    { key: 'outreach_dispatcher', name: 'Outreach Dispatcher', description: 'Sends outbound emails to prospects', tools: ['m3_send_outreach_email'] }
  ],
  tasks: [
    {
      key: 'enrich_lead',
      name: 'Enrich Lead',
      description: 'Enrich target prospect company and decision-maker profile',
      role: 'lead_researcher',
      tier: 'M0',
      tool: 'm0_lead_enrichment',
      params_schema: { 
        type: 'OBJECT',
        properties: { 
          company_domain: { type: 'STRING', description: 'Company domain to enrich' },
          prospect_name: { type: 'STRING', description: 'Prospect name' },
          prospect_role: { type: 'STRING', description: 'Prospect role/title' }
        },
        required: ['company_domain', 'prospect_name', 'prospect_role']
      },
      depends_on: [],
      dep_gate: 'all_succeeded'
    },
    {
      key: 'draft_outreach',
      name: 'Draft Outreach',
      description: 'Draft personalized outbound email sequence from enrichment output',
      role: 'outreach_writer',
      tier: 'M1',
      tool: 'm1_draft_outreach',
      params_schema: { 
        type: 'OBJECT',
        properties: { 
          enrichment_data: { type: 'OBJECT', description: 'Enriched lead data' },
          campaign_goal: { type: 'STRING', description: 'Goal of the outreach campaign' },
          tone: { type: 'STRING', description: 'Tone of the email (professional, casual, direct)' }
        },
        required: ['enrichment_data', 'campaign_goal', 'tone']
      },
      depends_on: ['enrich_lead'],
      dep_gate: 'all_succeeded'
    },
    {
      key: 'send_outreach_email',
      name: 'Send Outreach Email',
      description: 'Send outbound email to prospect',
      role: 'outreach_dispatcher',
      tier: 'M3',
      tool: 'm3_send_outreach_email',
      params_schema: { 
        type: 'OBJECT',
        properties: { 
          to: { type: 'STRING', description: 'Prospect email' },
          subject: { type: 'STRING', description: 'Email subject' },
          body: { type: 'STRING', description: 'Email body' },
          prospect_name: { type: 'STRING', description: 'Prospect name' }
        },
        required: ['to', 'subject', 'body', 'prospect_name']
      },
      depends_on: ['draft_outreach'],
      dep_gate: 'all_succeeded'
    }
  ],
  task_dependencies: [
    { task_key: 'draft_outreach', depends_on_task_key: 'enrich_lead', gate: 'all_succeeded' },
    { task_key: 'send_outreach_email', depends_on_task_key: 'draft_outreach', gate: 'all_succeeded' }
  ],
  default_config: { budget_cap_usd: '10', budget_cap_cents: 1000 }
};

// --- Blueprint Manifest for "Lane A E2E Check" ---
export const LANE_A_E2E_CHECK_BLUEPRINT: BlueprintManifestDto = {
  vertical_slug: 'internal',
  name: 'Lane A E2E Check',
  version: '1.0.0',
  description: 'End-to-end verification harness for native Lane A connectors: fetch, artifact, draft email, send email',
  roles: [
    { key: 'fetch_agent', name: 'Fetch Agent', description: 'Fetches source content over HTTP', tools: ['web.fetch'] },
    { key: 'report_agent', name: 'Report Agent', description: 'Stores the fetched report as a versioned artifact', tools: ['artifact.write'] },
    { key: 'draft_agent', name: 'Draft Agent', description: 'Stages an email draft', tools: ['email.create_draft'] },
    { key: 'dispatch_agent', name: 'Dispatch Agent', description: 'Sends the email (human-gated)', tools: ['email.send'] }
  ],
  tasks: [
    {
      key: 'fetch_source',
      name: 'Fetch Source',
      description: 'Fetch source content over HTTP',
      role: 'fetch_agent',
      tier: 'M0',
      tool: 'web.fetch',
      params_schema: {
        type: 'OBJECT',
        properties: {
          url: { type: 'STRING', description: 'URL to fetch' },
          method: { type: 'STRING', description: 'HTTP method' }
        },
        required: ['url']
      },
      depends_on: [],
      dep_gate: 'all_succeeded'
    },
    {
      key: 'store_report',
      name: 'Store Report',
      description: 'Store the fetched report as a versioned artifact',
      role: 'report_agent',
      tier: 'M1',
      tool: 'artifact.write',
      params_schema: {
        type: 'OBJECT',
        properties: {
          artifactType: { type: 'STRING', description: 'Type of artifact' },
          payload: { type: 'STRING', description: 'Base64-encoded payload' },
          mimeType: { type: 'STRING', description: 'MIME type' }
        },
        required: ['artifactType', 'payload']
      },
      depends_on: ['fetch_source'],
      dep_gate: 'all_succeeded'
    },
    {
      key: 'draft_email',
      name: 'Draft Email',
      description: 'Stage an email draft (no external send)',
      role: 'draft_agent',
      tier: 'M1',
      tool: 'email.create_draft',
      params_schema: {
        type: 'OBJECT',
        properties: {
          to: { type: 'STRING', description: 'Recipient email' },
          subject: { type: 'STRING', description: 'Email subject' },
          body: { type: 'STRING', description: 'Email body' }
        },
        required: ['to', 'subject', 'body']
      },
      depends_on: ['store_report'],
      dep_gate: 'all_succeeded'
    },
    {
      key: 'send_email',
      name: 'Send Email',
      description: 'Send the email via provider (human-gated)',
      role: 'dispatch_agent',
      tier: 'M3',
      tool: 'email.send',
      params_schema: {
        type: 'OBJECT',
        properties: {
          to: { type: 'STRING', description: 'Recipient email' },
          subject: { type: 'STRING', description: 'Email subject' },
          body: { type: 'STRING', description: 'Email body' },
          provider: { type: 'STRING', description: 'Email provider (sendgrid, resend)' },
          from: { type: 'STRING', description: 'Sender email address' }
        },
        required: ['to', 'subject', 'body']
      },
      depends_on: ['draft_email'],
      dep_gate: 'all_succeeded'
    }
  ],
  task_dependencies: [
    { task_key: 'store_report', depends_on_task_key: 'fetch_source', gate: 'all_succeeded' },
    { task_key: 'draft_email', depends_on_task_key: 'store_report', gate: 'all_succeeded' },
    { task_key: 'send_email', depends_on_task_key: 'draft_email', gate: 'all_succeeded' }
  ],
  default_config: { budget_cap_usd: '10', budget_cap_cents: 1000 }
};

// Blueprint registry
export const BLUEPRINTS = {
  ai_visibility_audit: AI_VISIBILITY_AUDIT_BLUEPRINT,
  sales_outbound_campaign: SALES_OUTBOUND_CAMPAIGN_BLUEPRINT,
  lane_a_e2e_check: LANE_A_E2E_CHECK_BLUEPRINT
} as const;

export type BlueprintKey = keyof typeof BLUEPRINTS;

// Backwards compatibility
export const BLUEPRINT_MANIFEST = AI_VISIBILITY_AUDIT_BLUEPRINT;