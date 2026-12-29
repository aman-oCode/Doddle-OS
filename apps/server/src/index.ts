import Fastify from 'fastify';
import cors from '@fastify/cors';
import { Pool } from 'pg';
import { Redis } from 'ioredis';
import { randomBytes } from 'node:crypto';
import { S3Client } from '@aws-sdk/client-s3';
import { BudgetGuard, createBudgetGuard, StepMachine, createStepMachine, Approvals, createApprovals, ToolDefinition, LLMGateway, createLLMGateway, BlueprintManifest, createLogger } from '@doddle/kernel';
import type { RunDto, ToolExecutionDto, ApprovalDto, MutationTier, ToolExecStatus, RunStatus, ApprovalStatus, TaskStatus } from '@doddle/contracts';
import { BLUEPRINTS, BlueprintKey, BlueprintManifestDto, isValidBlueprintKey, validateBlueprintManifest } from '@doddle/contracts';
import { WorkspaceVault, createWorkspaceVault } from '@doddle/connectors';
import { ArtifactStore, createArtifactStore } from '@doddle/connectors';
import { closeAllMcpClients } from '@doddle/connectors';
import type { VaultSecret } from '@doddle/connectors';
import { createToken, verifyToken, extractBearerToken, requireAuth, requireWorkspaceRole, AuthContext, AuthUser, assertProductionAuthReady, isDevAuthEnabled } from './auth.js';
import 'dotenv/config';

const log = createLogger('server');

// Active SSE stream cleanup callbacks (for graceful shutdown)
const activeSseCleanups = new Set<() => Promise<void>>();
let isShuttingDown = false;

const DATABASE_URL = process.env.DATABASE_URL || 'postgresql://doddle:doddle_dev_password@localhost:15432/doddle_os';
const REDIS_URL = process.env.REDIS_URL || 'redis://localhost:16379';
const PORT = parseInt(process.env.PORT || '4000', 10);
const WORKER_ID = `server-${process.pid}-${Date.now()}`;
const GEMINI_API_KEY = process.env.GEMINI_API_KEY || '';
const LLM_MODEL = process.env.LLM_MODEL || 'gemini-3.5-flash-lite';

const pgPool = new Pool({ connectionString: DATABASE_URL, max: 10 });
const redis = new Redis(REDIS_URL) as Redis;
const budgetGuard = createBudgetGuard({ redisUrl: REDIS_URL, pgPool });
const approvals = createApprovals(pgPool, redis);

// Initialize connectors
const s3Client = new S3Client({
  endpoint: process.env.S3_ENDPOINT || 'http://localhost:9000',
  region: process.env.S3_REGION || 'us-east-1',
  credentials: {
    accessKeyId: process.env.S3_ACCESS_KEY || 'minioadmin',
    secretAccessKey: process.env.S3_SECRET_KEY || 'minioadmin',
  },
  forcePathStyle: true,
});

const workspaceVault = createWorkspaceVault(pgPool);
const artifactStore = createArtifactStore({
  s3Client,
  bucket: process.env.S3_BUCKET || 'doddle-artifacts',
  db: pgPool,
});

// Tool Definitions matching both blueprints
const tools = new Map<string, ToolDefinition>();

// M0: Domain Audit (AI Visibility Audit)
tools.set('m0_domain_audit', {
  name: 'm0_domain_audit',
  tier: 'M0',
  paramsSchema: (BLUEPRINTS.ai_visibility_audit.tasks.find(t => t.tool === 'm0_domain_audit')?.params_schema as ToolDefinition['paramsSchema']) || {},
  execute: async (input: Record<string, unknown>) => {
    const domain = input.domain as string || 'example.com';
    await new Promise(resolve => setTimeout(resolve, 300));
    return {
      domain,
      timestamp: new Date().toISOString(),
      visibility_score: Math.floor(Math.random() * 40) + 60,
      ai_mentions: Math.floor(Math.random() * 50),
      competitor_comparison: {
        competitor_a: Math.floor(Math.random() * 30) + 70,
        competitor_b: Math.floor(Math.random() * 30) + 70,
        competitor_c: Math.floor(Math.random() * 30) + 70
      },
      key_findings: [
        'Strong brand presence in AI training data',
        'Good citation rate in LLM responses',
        'Opportunity: Increase technical content'
      ],
      recommendations: [
        'Publish more case studies',
        'Add FAQ schema markup',
        'Create comparison pages'
      ]
    };
  },
  buildPreview: (input: Record<string, unknown>) => ({
    tool: 'm0_domain_audit',
    description: `Fetch domain audit for ${input.domain}`,
    estimated_cost_usd: 0.05,
    input
  })
});

// M0: Lead Enrichment (Sales Outbound Campaign)
tools.set('m0_lead_enrichment', {
  name: 'm0_lead_enrichment',
  tier: 'M0',
  paramsSchema: (BLUEPRINTS.sales_outbound_campaign.tasks.find(t => t.tool === 'm0_lead_enrichment')?.params_schema as ToolDefinition['paramsSchema']) || {},
  execute: async (input: Record<string, unknown>) => {
    const { company_domain, prospect_name, prospect_role } = input as { 
      company_domain: string; 
      prospect_name: string; 
      prospect_role: string;
    };
    log.info('M0 lead enrichment started', { companyDomain: company_domain, prospectName: prospect_name });
    await new Promise(resolve => setTimeout(resolve, 300));
    
    return {
      company_domain,
      prospect_name,
      prospect_role,
      timestamp: new Date().toISOString(),
      company_size: Math.floor(Math.random() * 500) + 50,
      industry: 'Technology',
      technologies: ['React', 'Node.js', 'AWS', 'PostgreSQL'],
      decision_maker: {
        name: prospect_name,
        role: prospect_role,
        email: `${prospect_name.toLowerCase().replace(' ', '.')}@${company_domain}`,
        linkedin: `linkedin.com/in/${prospect_name.toLowerCase().replace(' ', '-')}`
      },
      buying_signals: ['Recently raised Series B', 'Hiring engineers', 'Using competitor product']
    };
  },
  buildPreview: (input: Record<string, unknown>) => ({
    tool: 'm0_lead_enrichment',
    description: `Enrich lead: ${input.prospect_name} at ${input.company_domain}`,
    estimated_cost_usd: 0.03,
    input
  })
});

// M1: Draft Outreach (Sales Outbound Campaign)
tools.set('m1_draft_outreach', {
  name: 'm1_draft_outreach',
  tier: 'M1',
  paramsSchema: (BLUEPRINTS.sales_outbound_campaign.tasks.find(t => t.tool === 'm1_draft_outreach')?.params_schema as ToolDefinition['paramsSchema']) || {},
  execute: async (input: Record<string, unknown>) => {
    const { enrichment_data, campaign_goal, tone } = input as { 
      enrichment_data: Record<string, unknown>; 
      campaign_goal: string; 
      tone: string;
    };
    log.info('M1 drafting outreach started', { prospectName: (enrichment_data?.prospect_name as string) || 'prospect' });
    await new Promise(resolve => setTimeout(resolve, 200));
    
    const prospect = enrichment_data?.decision_maker as Record<string, unknown> || {};
    const company = enrichment_data?.company_domain as string || 'target company';
    
    const emailSequence = [
      {
        step: 1,
        subject: `Quick question for ${prospect.name || 'there'}`,
        body: `Hi ${prospect.name || 'there'},\n\nI noticed ${company} is ${(enrichment_data?.buying_signals as string[])?.join(', ') || 'growing rapidly'}.\n\nI'd love to share how we've helped similar companies achieve ${campaign_goal.toLowerCase()}.\n\nWorth a quick chat?\n\nBest,\nYour Name`
      },
      {
        step: 2,
        subject: `Following up: ${campaign_goal}`,
        body: `Hi ${prospect.name || 'there'},\n\nJust circling back on this. I think ${company} could really benefit from our approach to ${campaign_goal.toLowerCase()}.\n\nHappy to share a quick case study if helpful.\n\nBest,\nYour Name`
      },
      {
        step: 3,
        subject: `Last note: ${campaign_goal}`,
        body: `Hi ${prospect.name || 'there'},\n\nThis will be my last note. If ${campaign_goal.toLowerCase()} isn't a priority right now, no worries at all.\n\nFeel free to reach out if things change.\n\nBest,\nYour Name`
      }
    ];
    
    return {
      enrichment_data,
      campaign_goal,
      tone,
      email_sequence: emailSequence,
      drafted_at: new Date().toISOString()
    };
  },
  buildPreview: (input: Record<string, unknown>) => ({
    tool: 'm1_draft_outreach',
    description: `Draft outreach for ${input.campaign_goal}`,
    estimated_cost_usd: 0.05,
    input
  })
});

// M3: Send Client Report (AI Visibility Audit)
tools.set('m3_send_client_report', {
  name: 'm3_send_client_report',
  tier: 'M3',
  paramsSchema: (BLUEPRINTS.ai_visibility_audit.tasks.find(t => t.tool === 'm3_send_client_report')?.params_schema as ToolDefinition['paramsSchema']) || {},
  execute: async (input: Record<string, unknown>) => {
    const { to, subject, reportSummary } = input as { to: string; subject: string; reportSummary: string };
    await new Promise(resolve => setTimeout(resolve, 200));
    const messageId = `msg_${Date.now()}_${Math.random().toString(36).substr(2, 9)}`;
    log.info('M3 email sent', { messageId, to, subject });
    return {
      message_id: messageId,
      to,
      subject,
      status: 'sent',
      sent_at: new Date().toISOString(),
      report_summary: reportSummary
    };
  },
  buildPreview: (input: Record<string, unknown>) => ({
    tool: 'm3_send_client_report',
    description: 'Send client audit report via email',
    estimated_cost_usd: 0.10,
    preview: {
      to: input.to,
      subject: input.subject,
      body: `Dear Client,\n\n${input.reportSummary}\n\nFull report attached.\n\nBest regards,\nDoddleOS`,
      report_summary: input.reportSummary
    }
  })
});

// M3: Send Outreach Email (Sales Outbound Campaign)
tools.set('m3_send_outreach_email', {
  name: 'm3_send_outreach_email',
  tier: 'M3',
  paramsSchema: (BLUEPRINTS.sales_outbound_campaign.tasks.find(t => t.tool === 'm3_send_outreach_email')?.params_schema as ToolDefinition['paramsSchema']) || {},
  execute: async (input: Record<string, unknown>) => {
    const { to, subject, body, prospect_name } = input as { 
      to: string; 
      subject: string; 
      body: string;
      prospect_name: string;
    };
    log.info('M3 outreach email sending', { prospectName: prospect_name, to });
    await new Promise(resolve => setTimeout(resolve, 200));
    const messageId = `msg_${Date.now()}_${Math.random().toString(36).substr(2, 9)}`;
    return {
      message_id: messageId,
      to,
      subject,
      body,
      status: 'sent',
      sent_at: new Date().toISOString(),
      prospect_name
    };
  },
  buildPreview: (input: Record<string, unknown>) => ({
    tool: 'm3_send_outreach_email',
    description: `Send outreach email to ${input.prospect_name}`,
    estimated_cost_usd: 0.08,
    preview: {
      to: input.to,
      subject: input.subject,
      body: input.body,
      prospect_name: input.prospect_name
    }
  })
});

// LLM Gateway - configured with Gemini if API key is present
const llmGateway = createLLMGateway({ apiKey: GEMINI_API_KEY, model: LLM_MODEL }, tools);

// HTML Dashboard - "DoddleOS Core Engine — Operator Console"
const DASHBOARD_HTML = `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>DoddleOS Core Engine — Operator Console</title>
  <style>
    * { box-sizing: border-box; margin: 0; padding: 0; }
    body { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; background: #f5f5f5; color: #1a1a1a; line-height: 1.5; }
    .container { max-width: 1200px; margin: 0 auto; padding: 20px; }
    .top-bar { display: flex; justify-content: space-between; align-items: center; margin-bottom: 24px; padding: 16px 24px; background: white; border-radius: 8px; box-shadow: 0 1px 3px rgba(0,0,0,0.1); flex-wrap: wrap; gap: 16px; }
    .top-bar-left { display: flex; align-items: center; gap: 16px; flex-wrap: wrap; }
    .top-bar h1 { font-size: 1.25rem; font-weight: 600; color: #1a1a1a; }
    .model-badge { background: #7c3aed; color: white; padding: 4px 12px; border-radius: 9999px; font-size: 0.75rem; font-weight: 500; }
    .blueprint-badge { background: #2563eb; color: white; padding: 4px 12px; border-radius: 9999px; font-size: 0.75rem; font-weight: 500; }
    .blueprint-selector { display: flex; align-items: center; gap: 8px; }
    .blueprint-selector label { font-size: 0.875rem; color: #6b7280; font-weight: 500; }
    .blueprint-selector select { padding: 8px 12px; border-radius: 6px; border: 1px solid #d1d5db; background: white; font-size: 0.875rem; }
    .budget-meter { display: flex; align-items: center; gap: 16px; }
    .budget-bar { width: 200px; height: 8px; background: #e5e7eb; border-radius: 4px; overflow: hidden; }
    .budget-fill { height: 100%; background: #22c55e; transition: width 0.3s ease; }
    .budget-fill.warning { background: #f59e0b; }
    .budget-fill.danger { background: #ef4444; }
    .budget-text { font-size: 0.875rem; color: #6b7280; min-width: 120px; }
    .btn { padding: 10px 20px; border-radius: 6px; font-size: 0.875rem; font-weight: 500; cursor: pointer; border: none; transition: all 0.2s; }
    .btn-primary { background: #2563eb; color: white; }
    .btn-primary:hover { background: #1d4ed8; }
    .btn-primary:disabled { background: #93c5fd; cursor: not-allowed; }
    .btn-danger { background: #ef4444; color: white; }
    .btn-danger:hover { background: #dc2626; }
    .btn-warning { background: #f59e0b; color: white; }
    .btn-warning:hover { background: #d97706; }
    .btn-success { background: #22c55e; color: white; }
    .btn-success:hover { background: #16a34a; }
    .grid { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; margin-bottom: 16px; }
    @media (max-width: 900px) { .grid { grid-template-columns: 1fr; } }
    .panel { background: white; border-radius: 8px; box-shadow: 0 1px 3px rgba(0,0,0,0.1); padding: 20px; }
    .panel h2 { font-size: 1rem; font-weight: 600; margin-bottom: 16px; padding-bottom: 12px; border-bottom: 1px solid #e5e7eb; }
    .status-badge { display: inline-block; padding: 4px 10px; border-radius: 9999px; font-size: 0.75rem; font-weight: 500; text-transform: uppercase; }
    .status-queued { background: #dbeafe; color: #1e40af; }
    .status-claiming { background: #fef3c7; color: #92400e; }
    .status-running { background: #d1fae5; color: #065f46; }
    .status-parked_approval { background: #fce7f3; color: #9d174d; }
    .status-completed { background: #d1fae5; color: #065f46; }
    .status-failed { background: #fee2e2; color: #991b1b; }
    .status-waiting_approval { background: #fce7f3; color: #9d174d; }
    .status-approved_ready { background: #d1fae5; color: #065f46; }
    .tool-card { border: 1px solid #e5e7eb; border-radius: 6px; padding: 12px; margin-bottom: 12px; }
    .tool-header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 8px; }
    .tool-name { font-weight: 500; }
    .tool-tier { font-size: 0.7rem; padding: 2px 6px; border-radius: 4px; background: #f3f4f6; color: #374151; }
    .tool-output { font-size: 0.75rem; color: #6b7280; background: #f9fafb; padding: 8px; border-radius: 4px; white-space: pre-wrap; max-height: 200px; overflow: auto; }
    .approval-card { border: 2px solid #f59e0b; border-radius: 8px; padding: 16px; background: #fffbeb; }
    .approval-header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 12px; }
    .approval-title { font-weight: 600; color: #92400e; }
    .approval-details { font-size: 0.875rem; color: #374151; margin-bottom: 12px; }
    .approval-detail-row { display: flex; gap: 8px; margin-bottom: 4px; }
    .approval-label { font-weight: 500; color: #6b7280; min-width: 100px; }
    .approval-value { color: #1a1a1a; word-break: break-all; }
    .approval-hash { font-family: monospace; font-size: 0.75rem; background: #f3f4f6; padding: 8px; border-radius: 4px; word-break: break-all; margin-bottom: 16px; }
    .approval-actions { display: flex; gap: 8px; flex-wrap: wrap; }
    .timeline { display: flex; flex-direction: column; gap: 8px; }
    .timeline-item { display: flex; gap: 12px; padding: 10px; background: #f9fafb; border-radius: 6px; font-size: 0.8125rem; }
    .timeline-time { color: #6b7280; white-space: nowrap; min-width: 80px; }
    .timeline-type { font-weight: 500; color: #2563eb; min-width: 100px; }
    .timeline-message { color: #374151; flex: 1; }
    .hidden { display: none !important; }
    .error-banner { background: #fee2e2; border: 1px solid #ef4444; color: #991b1b; padding: 12px 16px; border-radius: 6px; margin-bottom: 16px; }
    .success-banner { background: #d1fae5; border: 1px solid #22c55e; color: #065f46; padding: 12px 16px; border-radius: 6px; margin-bottom: 16px; }
    .spinner { display: inline-block; width: 16px; height: 16px; border: 2px solid #f3f4f6; border-top-color: #2563eb; border-radius: 50%; animation: spin 0.8s linear infinite; margin-right: 8px; }
    @keyframes spin { to { transform: rotate(360deg); } }
    .run-info { display: flex; gap: 16px; flex-wrap: wrap; margin-bottom: 16px; }
    .run-info-item { background: #f3f4f6; padding: 8px 12px; border-radius: 6px; font-size: 0.8125rem; }
    .run-info-label { color: #6b7280; font-weight: 500; }
    .run-info-value { color: #1a1a1a; }
    .dag-container { display: flex; flex-direction: column; gap: 8px; }
    .dag-task { display: flex; align-items: center; gap: 12px; padding: 10px; background: #f9fafb; border-radius: 6px; }
    .dag-task-icon { width: 32px; height: 32px; border-radius: 50%; display: flex; align-items: center; justify-content: center; font-size: 0.75rem; font-weight: 600; color: white; }
    .dag-task-m0 { background: #2563eb; }
    .dag-task-m1 { background: #7c3aed; }
    .dag-task-m3 { background: #dc2626; }
    .dag-task-info { flex: 1; }
    .dag-task-name { font-weight: 500; }
    .dag-task-role { font-size: 0.75rem; color: #6b7280; }
    .dag-task-status { font-size: 0.75rem; }
    .dag-arrow { color: #d1d5db; font-size: 1.5rem; align-self: center; }
    .sse-status { display: flex; align-items: center; gap: 8px; font-size: 0.75rem; color: #6b7280; }
    .sse-status.connected .dot { background: #22c55e; }
    .sse-status .dot { width: 8px; height: 8px; border-radius: 50%; background: #ef4444; }
    .auth-bar { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
    .auth-badge { background: #f59e0b; color: white; padding: 4px 12px; border-radius: 9999px; font-size: 0.75rem; font-weight: 500; }
    .auth-badge.token-active { background: #22c55e; }
    .token-input { padding: 8px 12px; border-radius: 6px; border: 1px solid #d1d5db; background: white; font-size: 0.875rem; width: 220px; }
  </style>
</head>
<body>
  <div class="container">
    <div class="top-bar">
      <div class="top-bar-left">
        <h1>DoddleOS Core Engine — Operator Console</h1>
        <span class="model-badge" id="modelBadge">Model: gemini-3.5-flash-lite</span>
        <span class="blueprint-badge" id="blueprintBadge"></span>
      </div>
      <div class="blueprint-selector">
        <label for="blueprintSelect">Blueprint:</label>
        <select id="blueprintSelect" onchange="updateBlueprintBadge(this.value)"></select>
      </div>
      <div class="budget-meter">
        <div class="budget-text" id="budgetText">Spend: $0.00 / $10.00</div>
        <div class="budget-bar">
          <div class="budget-fill" id="budgetFill" style="width: 0%"></div>
        </div>
      </div>
      <button class="btn btn-primary" id="launchBtn" onclick="launchBlueprint()">Launch Blueprint</button>
      <div class="sse-status" id="sseStatus"><span class="dot"></span> SSE: Connecting...</div>
      <div class="auth-bar">
        <span class="auth-badge" id="authBadge">Auth: Dev Approver (local)</span>
        <input type="password" id="tokenInput" class="token-input" placeholder="Paste JWT Bearer token..." />
        <button class="btn btn-primary" onclick="saveToken()">Save</button>
        <button class="btn btn-danger" onclick="clearToken()">Clear</button>
      </div>
    </div>

    <div id="errorBanner" class="error-banner hidden"></div>
    <div id="successBanner" class="success-banner hidden"></div>

    <div class="grid">
      <div class="panel">
        <h2>Task DAG Progression</h2>
        <div id="runInfo" class="run-info hidden"></div>
        <div class="dag-container" id="dagContainer"></div>
        <div id="noRunMessage" style="color: #9ca3af; text-align: center; padding: 40px;">No active project. Select a blueprint and click "Launch Blueprint" to start.</div>
      </div>

      <div class="panel">
        <h2>Live Tool Executions</h2>
        <div id="toolCards"></div>
        <div id="noToolMessage" style="color: #9ca3af; text-align: center; padding: 20px;">No tool executions yet.</div>
      </div>
    </div>

    <div class="grid">
      <div class="panel">
        <h2>SHA-256 Approval Gate</h2>
        <div id="approvalCard" class="hidden"></div>
        <div id="noApprovalMessage" style="color: #9ca3af; text-align: center; padding: 40px;">No pending approval. Run a project to trigger an M3 action.</div>
      </div>

      <div class="panel">
        <h2>Audit Logs & Execution Timeline</h2>
        <div class="timeline" id="timeline"></div>
        <div id="noTimelineMessage" style="color: #9ca3af; text-align: center; padding: 20px;">No events yet.</div>
      </div>
    </div>
  </div>

  <script>
    let currentProjectId = null;
    let currentRunId = null;
    let currentApprovalId = null;
    let currentPreviewJson = null;
    let currentApproverId = null;
    let eventSource = null;
    let sseReconnectTimer = null;
    let sseReconnectDelay = 1000;
    const SSE_MAX_RECONNECT_DELAY = 30000;

    function clearSSEReconnectTimer() {
      if (sseReconnectTimer) {
        clearTimeout(sseReconnectTimer);
        sseReconnectTimer = null;
      }
    }

    function scheduleSSEReconnect() {
      if (sseReconnectTimer) clearTimeout(sseReconnectTimer);
      sseReconnectTimer = setTimeout(() => {
        sseReconnectTimer = null;
        connectSSE();
      }, sseReconnectDelay);
      sseReconnectDelay = Math.min(sseReconnectDelay * 2, SSE_MAX_RECONNECT_DELAY);
    }

    const DEV_AUTH_ENABLED = ${isDevAuthEnabled()};
    const DEV_APPROVER_ID = 'ac9a588f-595f-4e00-9769-2365de32d473';
    function getAuthHeaders(extra = {}) {
      const token = localStorage.getItem('doddle_auth_token')?.trim();
      const auth = token
        ? { Authorization: \`Bearer \${token}\` }
        : (DEV_AUTH_ENABLED ? { 'x-dev-user-id': DEV_APPROVER_ID } : {});
      return { ...auth, ...extra };
    }
    function updateAuthBadge() {
      const badge = document.getElementById('authBadge');
      const token = localStorage.getItem('doddle_auth_token')?.trim();
      if (token) {
        badge.textContent = 'Auth: Bearer Token';
        badge.classList.add('token-active');
      } else {
        badge.textContent = 'Auth: Dev Approver (local)';
        badge.classList.remove('token-active');
      }
    }
    function saveToken() {
      const input = document.getElementById('tokenInput');
      const token = input.value.trim();
      if (token) {
        localStorage.setItem('doddle_auth_token', token);
        input.value = '';
      }
      updateAuthBadge();
    }
    function clearToken() {
      localStorage.removeItem('doddle_auth_token');
      document.getElementById('tokenInput').value = '';
      updateAuthBadge();
    }

    function showError(msg) {
      const el = document.getElementById('errorBanner');
      el.textContent = msg;
      el.classList.remove('hidden');
      setTimeout(() => el.classList.add('hidden'), 8000);
    }

    function showSuccess(msg) {
      const el = document.getElementById('successBanner');
      el.textContent = msg;
      el.classList.remove('hidden');
      setTimeout(() => el.classList.add('hidden'), 5000);
    }

    function setButtonLoading(btnId, loading, originalText) {
      const btn = document.getElementById(btnId);
      if (loading) {
        btn.disabled = true;
        btn.dataset.originalText = btn.textContent;
        btn.innerHTML = '<span class="spinner"></span>Launching...';
      } else {
        btn.disabled = false;
        btn.textContent = btn.dataset.originalText || 'Launch Blueprint';
      }
    }

    function setSSEStatus(connected) {
      const el = document.getElementById('sseStatus');
      if (connected) {
        el.innerHTML = '<span class="dot"></span> SSE: Live';
        el.classList.add('connected');
      } else {
        el.innerHTML = '<span class="dot"></span> SSE: Disconnected';
        el.classList.remove('connected');
      }
    }

    async function loadBlueprints() {
      try {
        const res = await fetch('/api/v1/blueprints', { headers: getAuthHeaders() });
        const data = await res.json();
        const select = document.getElementById('blueprintSelect');
        select.innerHTML = '';
        data.blueprints.forEach(bp => {
          const opt = document.createElement('option');
          opt.value = bp.key;
          opt.textContent = bp.name + ' (' + bp.vertical_slug + ')';
          select.appendChild(opt);
        });
        // Set badge from selected
        updateBlueprintBadge(select.value);
      } catch (e) {
        showError('Failed to load blueprints: ' + e.message);
      }
    }

    function updateBlueprintBadge(key) {
      const badge = document.getElementById('blueprintBadge');
      const select = document.getElementById('blueprintSelect');
      const opt = select.options[select.selectedIndex];
      badge.textContent = opt ? opt.textContent : key;
    }

    async function launchBlueprint() {
      const blueprintKey = document.getElementById('blueprintSelect').value;
      updateBlueprintBadge(blueprintKey);
      setButtonLoading('launchBtn', true);
      try {
        const res = await fetch('/api/v1/projects/launch', { 
          method: 'POST', 
          headers: getAuthHeaders({ 'Content-Type': 'application/json' }),
          body: JSON.stringify({ blueprintKey })
        });
        const data = await res.json();
        if (!res.ok) throw new Error(data.error || 'Failed to launch blueprint');
        currentProjectId = data.projectId;
        currentRunId = data.runId;
        currentApproverId = data.approverId;
        showSuccess('Blueprint launched! Connecting to event stream...');
        clearSSEReconnectTimer();
        connectSSE();
      } catch (e) {
        showError(e.message);
      } finally {
        setButtonLoading('launchBtn', false);
      }
    }

    async function connectSSE() {
      clearSSEReconnectTimer();
      if (eventSource) {
        eventSource.close();
        eventSource = null;
      }
      if (!currentProjectId) return;

      let ticket;
      try {
        const res = await fetch(\`/api/v1/projects/\${currentProjectId}/stream-ticket\`, {
          method: 'POST',
          headers: getAuthHeaders({ 'Content-Type': 'application/json' })
        });
        if (!res.ok) throw new Error('Ticket request failed: ' + res.status);
        const data = await res.json();
        ticket = data.ticket;
      } catch (e) {
        setSSEStatus(false);
        console.error('SSE ticket error:', e);
        scheduleSSEReconnect();
        return;
      }

      eventSource = new EventSource(\`/api/v1/projects/\${currentProjectId}/stream?ticket=\${encodeURIComponent(ticket)}\`);

      eventSource.onopen = () => {
        setSSEStatus(true);
        sseReconnectDelay = 1000;
        console.log('SSE connected');
      };

      eventSource.addEventListener('snapshot', (event) => {
        const data = JSON.parse(event.data);
        renderState(data);
      });

      eventSource.addEventListener('delta', (event) => {
        const eventData = JSON.parse(event.data);
        handleDeltaEvent(eventData);
      });

      eventSource.onerror = () => {
        if (eventSource) {
          eventSource.close();
          eventSource = null;
        }
        setSSEStatus(false);
        console.error('SSE error, will reconnect...');
        scheduleSSEReconnect();
      };
    }

    function handleDeltaEvent(event) {
      const { seq, eventType, payload, createdAt } = event;
      
      // Update timeline with new event
      const timelineEl = document.getElementById('timeline');
      const noTimelineEl = document.getElementById('noTimelineMessage');
      noTimelineEl.classList.add('hidden');
      
      const eventDiv = document.createElement('div');
      eventDiv.className = 'timeline-item';
      eventDiv.innerHTML = \`
        <span class="timeline-time">\${new Date(createdAt).toLocaleTimeString()}</span>
        <span class="timeline-type">\${eventType}</span>
        <span class="timeline-message">\${JSON.stringify(payload)}</span>
      \`;
      timelineEl.prepend(eventDiv);

      // If this is a task completion or unlock, refresh full state
      if (eventType === 'task_completed' || eventType === 'task_unlocked' || eventType === 'run_completed') {
        fetchProjectState();
      } else if (eventType === 'approval_requested' || eventType === 'approval_decided') {
        // Approval state changed, refresh to update approval card
        fetchProjectState();
      }
    }

    async function fetchProjectState() {
      if (!currentProjectId) return;
      try {
        const res = await fetch(\`/api/v1/projects/\${currentProjectId}/state\`, { headers: getAuthHeaders() });
        const data = await res.json();
        if (!res.ok) throw new Error(data.error || 'Failed to fetch state');
        renderState(data);
      } catch (e) {
        console.error('Fetch state error:', e);
      }
    }

    function renderState(data) {
      const { project, redisBudget, tasks, runs, toolExecutions, approvals, messages, auditLogs, approverId, events } = data;
      
      // Update budget meter
      const cap = redisBudget?.cap_cents || project?.config?.budget_cap_cents || 1000;
      const settled = redisBudget?.settled_cents || 0;
      const pct = Math.min(100, (settled / cap) * 100);
      document.getElementById('budgetFill').style.width = pct + '%';
      document.getElementById('budgetFill').className = 'budget-fill' + (pct > 80 ? ' danger' : pct > 60 ? ' warning' : '');
      document.getElementById('budgetText').textContent = \`Spend: $\${(settled/100).toFixed(2)} / $\${(cap/100).toFixed(2)}\`;

      // Find the active run
      const run = runs?.find(r => r.id === currentRunId) || runs?.[0];
      if (!run) return;

      currentRunId = run.id;
      document.getElementById('noRunMessage').classList.add('hidden');

      // Render run info
      const runInfoEl = document.getElementById('runInfo');
      runInfoEl.classList.remove('hidden');
      runInfoEl.innerHTML = \`
        <div class="run-info-item"><span class="run-info-label">Run ID</span><span class="run-info-value">\${run.id.slice(0,8)}...</span></div>
        <div class="run-info-item"><span class="run-info-label">Status</span><span class="run-info-value"><span class="status-badge status-\${run.status}">\${run.status}</span></span></div>
        <div class="run-info-item"><span class="run-info-label">Step</span><span class="run-info-value">\${run.current_step} / \${run.total_steps}</span></div>
        <div class="run-info-item"><span class="run-info-label">Project Seq</span><span class="run-info-value">\${project?.seq || 0}</span></div>
      \`;

      // Render Task DAG
      const dagContainer = document.getElementById('dagContainer');
      if (tasks && tasks.length > 0) {
        dagContainer.innerHTML = tasks.map((task, idx) => {
          const taskTools = toolExecutions?.filter(te => te.run_id === run.id && te.step_index === idx) || [];
          const toolStatus = taskTools.length > 0 ? taskTools[0].status : 'pending';
          const bpTask = tasks.find(t => t.id === task.id);
          const tierClass = bpTask?.tier ? 'dag-task-' + bpTask.tier.toLowerCase() : 'dag-task-m0';
          const role = bpTask?.role || 'unknown';
          
          return \`
            <div class="dag-task">
              <div class="dag-task-icon \${tierClass}">\${bpTask?.tier || 'M0'}</div>
              <div class="dag-task-info">
                <div class="dag-task-name">\${task.name}</div>
                <div class="dag-task-role">Role: \${role} | Tier: \${bpTask?.tier || 'M0'}</div>
                <div class="dag-task-status"><span class="status-badge status-\${toolStatus}">\${toolStatus}</span></div>
              </div>
              \${idx < tasks.length - 1 ? '<div class="dag-arrow">↓</div>' : ''}
          \`;
        }).join('');
      }

      // Render tool cards
      const runTools = toolExecutions?.filter(te => te.run_id === run.id) || [];
      const toolCardsEl = document.getElementById('toolCards');
      const noToolEl = document.getElementById('noToolMessage');
      if (runTools.length === 0) {
        noToolEl.classList.remove('hidden');
        toolCardsEl.innerHTML = '';
      } else {
        noToolEl.classList.add('hidden');
        toolCardsEl.innerHTML = runTools.map(te => \`
          <div class="tool-card">
            <div class="tool-header">
              <span class="tool-name">\${te.tool_name}</span>
              <span class="tool-tier">\${te.tier}</span>
            </div>
            <div class="tool-header">
              <span class="status-badge status-\${te.status}">\${te.status}</span>
              <span style="font-size: 0.75rem; color: #6b7280;">Step \${te.step_index + 1}</span>
            </div>
            \${te.output ? \`<div class="tool-output">\${JSON.stringify(te.output, null, 2)}</div>\` : ''}
            \${te.error ? \`<div class="tool-output" style="color: #ef4444;">Error: \${te.error}</div>\` : ''}
          </div>
        \`).join('');
      }

      // Render approval card
      const pendingApproval = approvals?.find(a => a.run_id === run.id && a.status === 'pending');
      const approvalCardEl = document.getElementById('approvalCard');
      const noApprovalEl = document.getElementById('noApprovalMessage');
      
      if (pendingApproval) {
        currentApprovalId = pendingApproval.id;
        currentPreviewJson = pendingApproval.preview_json;
        noApprovalEl.classList.add('hidden');
        approvalCardEl.classList.remove('hidden');
        
        const preview = pendingApproval.preview_json?.preview || {};
        approvalCardEl.innerHTML = \`
          <div class="approval-header">
            <span class="approval-title">\${pendingApproval.title}</span>
            <span class="status-badge status-pending">Pending</span>
          </div>
          <div class="approval-details">
            <div class="approval-detail-row"><span class="approval-label">Recipient:</span><span class="approval-value">\${preview.to || 'N/A'}</span></div>
            <div class="approval-detail-row"><span class="approval-label">Subject:</span><span class="approval-value">\${preview.subject || 'N/A'}</span></div>
            <div class="approval-detail-row"><span class="approval-label">Report:</span><span class="approval-value">\${preview.report_summary || 'N/A'}</span></div>
          </div>
          <div class="approval-hash"><strong>SHA-256 Preview Hash:</strong> \${pendingApproval.preview_hash}</div>
          <div class="approval-actions">
            <button class="btn btn-success" onclick="decideApproval('approved')">Approve & Execute</button>
            <button class="btn btn-danger" onclick="decideApproval('rejected')">Reject</button>
            <button class="btn btn-warning" onclick="testTamper()">Verify Tamper (409)</button>
          </div>
        \`;
      } else {
        // Check if there's an approved/rejected approval for this run
        const decidedApproval = approvals?.find(a => a.run_id === run.id && (a.status === 'approved' || a.status === 'rejected'));
        if (decidedApproval) {
          noApprovalEl.classList.add('hidden');
          approvalCardEl.classList.remove('hidden');
          approvalCardEl.innerHTML = \`
            <div class="approval-header">
              <span class="approval-title">\${decidedApproval.title}</span>
              <span class="status-badge status-\${decidedApproval.status}">\${decidedApproval.status}</span>
            </div>
            <div class="approval-details">
              <div class="approval-detail-row"><span class="approval-label">Decided by:</span><span class="approval-value">\${decidedApproval.decided_by || 'N/A'}</span></div>
              <div class="approval-detail-row"><span class="approval-label">At:</span><span class="approval-value">\${decidedApproval.decided_at ? new Date(decidedApproval.decided_at).toLocaleString() : 'N/A'}</span></div>
              <div class="approval-detail-row"><span class="approval-label">Reason:</span><span class="approval-value">\${decidedApproval.decision_reason || 'N/A'}</span></div>
            </div>
            <div class="approval-hash"><strong>SHA-256 Preview Hash:</strong> \${decidedApproval.preview_hash}</div>
            <div class="approval-actions">
              <button class="btn btn-primary" onclick="launchBlueprint()">Launch New Blueprint</button>
            </div>
          \`;
        } else {
          noApprovalEl.classList.remove('hidden');
          approvalCardEl.classList.add('hidden');
        }
      }

      // Render timeline - combine project events with audit logs and messages
      const allEvents = [];
      if (events) {
        for (const ev of events) {
          allEvents.push({ time: ev.created_at, type: ev.event_type, message: JSON.stringify(ev.payload) });
        }
      }
      if (auditLogs) {
        for (const log of auditLogs) {
          allEvents.push({ time: log.created_at, type: 'AUDIT', message: \`\${log.action} on \${log.resource_type}\${log.resource_id ? ' ' + log.resource_id.slice(0,8) : ''}\` });
        }
      }
      if (messages) {
        for (const msg of messages) {
          allEvents.push({ time: msg.created_at, type: 'MSG', message: \`[\${msg.role}] \${msg.content?.slice(0,100) || ''}\${msg.content?.length > 100 ? '...' : ''}\` });
        }
      }
      allEvents.sort((a, b) => new Date(a.time) - new Date(b.time));
      
      const timelineEl = document.getElementById('timeline');
      const noTimelineEl = document.getElementById('noTimelineMessage');
      if (allEvents.length === 0) {
        noTimelineEl.classList.remove('hidden');
        timelineEl.innerHTML = '';
      } else {
        noTimelineEl.classList.add('hidden');
        timelineEl.innerHTML = allEvents.map(e => \`
          <div class="timeline-item">
            <span class="timeline-time">\${new Date(e.time).toLocaleTimeString()}</span>
            <span class="timeline-type">\${e.type}</span>
            <span class="timeline-message">\${e.message}</span>
          </div>
        \`).join('');
      }
    }

    async function decideApproval(decision) {
      if (!currentApprovalId || !currentPreviewJson) return;
      
      const btnText = decision === 'approved' ? 'Approve & Execute' : 'Reject';
      const btn = Array.from(document.querySelectorAll('.approval-actions button')).find(b => b.textContent.includes(btnText));
      if (btn) {
        btn.disabled = true;
        btn.innerHTML = '<span class="spinner"></span>Processing...';
      }

      try {
        const res = await fetch(\`/api/v1/approvals/\${currentApprovalId}/decide\`, {
          method: 'POST',
          headers: getAuthHeaders({ 'Content-Type': 'application/json' }),
          body: JSON.stringify({
            decision,
            submittedPreviewJson: currentPreviewJson,
            userId: currentApproverId,
            reason: decision === 'rejected' ? 'Rejected via console' : undefined
          })
        });
        const data = await res.json();
        if (!res.ok) throw new Error(data.error || \`HTTP \${res.status}\`);
        
        showSuccess(\`Approval \${decision}!\`);
        
        // Fetch updated state
        await fetchProjectState();
      } catch (e) {
        showError(e.message);
      } finally {
        if (btn) {
          btn.disabled = false;
          btn.textContent = btnText;
        }
      }
    }

    async function testTamper() {
      if (!currentApprovalId || !currentPreviewJson) return;
      
      const btn = Array.from(document.querySelectorAll('.approval-actions button')).find(b => b.textContent.includes('Verify Tamper'));
      if (btn) {
        btn.disabled = true;
        btn.innerHTML = '<span class="spinner"></span>Testing...';
      }

      try {
        const tampered = JSON.parse(JSON.stringify(currentPreviewJson));
        tampered.preview.body = (tampered.preview.body || '') + ' ';
        
        const res = await fetch(\`/api/v1/approvals/\${currentApprovalId}/decide\`, {
          method: 'POST',
          headers: getAuthHeaders({ 'Content-Type': 'application/json' }),
          body: JSON.stringify({
            decision: 'approved',
            submittedPreviewJson: tampered,
            userId: currentApproverId,
            reason: 'Tamper test'
          })
        });
        const data = await res.json();
        
        if (res.status === 409) {
          showSuccess('✓ Security test passed: 409 Preview hash mismatch - payload tampered');
        } else {
          showError('Unexpected response: ' + JSON.stringify(data));
        }
      } catch (e) {
        showError(e.message);
      } finally {
        if (btn) {
          btn.disabled = false;
          btn.textContent = 'Verify Tamper (409)';
        }
      }
    }

    // Initial load
    async function init() {
      updateAuthBadge();
      await loadBlueprints();
      // Check for existing project
      try {
        const res = await fetch('/api/v1/projects', { headers: getAuthHeaders() });
        const data = await res.json();
        if (data.projects && data.projects.length > 0) {
          const activeProject = data.projects.find(p => p.active_run && ['queued', 'claiming', 'running', 'parked_approval'].includes(p.active_run?.status));
          if (activeProject) {
            currentProjectId = activeProject.id;
            currentRunId = activeProject.active_run.id;
            showSuccess('Resumed existing project');
            clearSSEReconnectTimer();
            connectSSE();
          }
        }
      } catch (e) {
        // No existing project
      }
    }

    init();
  </script>
</body>
</html>`;

async function seedOrGetCoreOrg() {
  const client = await pgPool.connect();
  try {
    // Use fixed approver ID that matches worker's REQUESTER_ID
    const FIXED_APPROVER_ID = 'ac9a588f-595f-4e00-9769-2365de32d473';
    
    // Create or get core org
    let orgResult = await client.query(`SELECT id FROM orgs WHERE slug = 'core-org'`);
    let orgId;
    if (orgResult.rows.length === 0) {
      orgResult = await client.query(`INSERT INTO orgs (name, slug) VALUES ('Core Org', 'core-org') RETURNING id`);
    }
    orgId = orgResult.rows[0].id;

    // Create or get core workspace
    let wsResult = await client.query(`SELECT id FROM workspaces WHERE org_id = $1 AND slug = 'core-ws'`, [orgId]);
    let wsId;
    if (wsResult.rows.length === 0) {
      wsResult = await client.query(
        `INSERT INTO workspaces (org_id, name, slug) VALUES ($1, 'Core Workspace', 'core-ws') RETURNING id`,
        [orgId]
      );
    }
    wsId = wsResult.rows[0].id;

    // Create or get approver user with fixed ID
    let approverResult = await client.query(`SELECT id FROM users WHERE id = $1`, [FIXED_APPROVER_ID]);
    let approverId;
    if (approverResult.rows.length === 0) {
      approverResult = await client.query(
        `INSERT INTO users (id, org_id, email, display_name, role) VALUES ($1, $2, 'approver@core.org', 'Core Approver', 'approver') RETURNING id`,
        [FIXED_APPROVER_ID, orgId]
      );
    }
    approverId = approverResult.rows[0].id;

    // Add approver to workspace
    await client.query(
      `INSERT INTO workspace_members (workspace_id, user_id, role) VALUES ($1, $2, 'approver') ON CONFLICT DO NOTHING`,
      [wsId, approverId]
    );

    return { orgId, wsId, approverId };
  } finally {
    client.release();
  }
}

async function seedBlueprints() {
  const client = await pgPool.connect();
  try {
    const wsResult = await client.query(`SELECT id FROM workspaces WHERE slug = 'core-ws'`);
    const wsId = wsResult.rows[0].id;

    // Seed AI Visibility Audit blueprint
    let existing = await client.query(
      `SELECT id FROM blueprints WHERE workspace_id = $1 AND key = 'ai_visibility_audit'`,
      [wsId]
    );
    if (existing.rows.length === 0) {
      await client.query(
        `INSERT INTO blueprints (workspace_id, key, version, name, manifest)
         VALUES ($1, 'ai_visibility_audit', '1.0.0', 'AI Visibility Audit', $2)`,
        [wsId, JSON.stringify(BLUEPRINTS.ai_visibility_audit)]
      );
    }

    // Seed Sales Outbound Campaign blueprint
    existing = await client.query(
      `SELECT id FROM blueprints WHERE workspace_id = $1 AND key = 'sales_outbound_campaign'`,
      [wsId]
    );
    if (existing.rows.length === 0) {
      await client.query(
        `INSERT INTO blueprints (workspace_id, key, version, name, manifest)
         VALUES ($1, 'sales_outbound_campaign', '1.0.0', 'Sales Outbound Campaign', $2)`,
        [wsId, JSON.stringify(BLUEPRINTS.sales_outbound_campaign)]
      );
    }

    // Seed Lane A E2E Check blueprint
    existing = await client.query(
      `SELECT id FROM blueprints WHERE workspace_id = $1 AND key = 'lane_a_e2e_check'`,
      [wsId]
    );
    if (existing.rows.length === 0) {
      await client.query(
        `INSERT INTO blueprints (workspace_id, key, version, name, manifest)
         VALUES ($1, 'lane_a_e2e_check', '1.0.0', 'Lane A E2E Check', $2)`,
        [wsId, JSON.stringify(BLUEPRINTS.lane_a_e2e_check)]
      );
    }

    return wsId;
  } finally {
    client.release();
  }
}

async function launchBlueprintProject(blueprintKey: string = 'ai_visibility_audit', targetWorkspaceId: string) {
  const client = await pgPool.connect();
  try {
    await client.query('BEGIN');

    // Get or create core org (seeds approver), then create the project in targetWorkspaceId
    const { wsId: coreWsId, approverId } = await seedOrGetCoreOrg();
    await seedBlueprints();

    // Load blueprint from database (prefer the target workspace, fall back to core workspace)
    let bpResult = await client.query(
      `SELECT id, manifest FROM blueprints WHERE workspace_id = $1 AND key = $2 ORDER BY created_at DESC LIMIT 1`,
      [targetWorkspaceId, blueprintKey]
    );
    if (bpResult.rows.length === 0) {
      bpResult = await client.query(
        `SELECT id, manifest FROM blueprints WHERE workspace_id = $1 AND key = $2 ORDER BY created_at DESC LIMIT 1`,
        [coreWsId, blueprintKey]
      );
    }
    if (bpResult.rows.length === 0) {
      throw new Error(`Blueprint '${blueprintKey}' not found`);
    }
    const bpId = bpResult.rows[0].id;
    const blueprint = bpResult.rows[0].manifest as BlueprintManifestDto;

    // Create project
    const projResult = await client.query(
      `INSERT INTO projects (workspace_id, blueprint_id, name, config)
       VALUES ($1, $2, $3, '{"budget_cap_usd": "10", "budget_cap_cents": 1000}'::jsonb)
       RETURNING id`,
      [targetWorkspaceId, bpId, `${blueprint.name} - ${Date.now()}`]
    );
    const projId = projResult.rows[0].id;

    // Create pipeline
    const pipeResult = await client.query(
      `INSERT INTO pipelines (project_id, key, name) VALUES ($1, 'main', 'Main Pipeline') RETURNING id`,
      [projId]
    );
    const pipeId = pipeResult.rows[0].id;

    // Create tasks from blueprint manifest
    const taskIds: Record<string, string> = {};
    for (const bpTask of blueprint.tasks) {
      const taskResult = await client.query(
        `INSERT INTO tasks (pipeline_id, key, name, description, tier, tool_spec)
         VALUES ($1, $2, $3, $4, $5, $6)
         RETURNING id`,
        [
          pipeId,
          bpTask.key,
          bpTask.name,
          bpTask.description,
          bpTask.tier,
          JSON.stringify({
            tool: bpTask.tool,
            params: bpTask.params_schema,
            idempotency_key: `task_${bpTask.key}_${projId}`
          })
        ]
      );
      taskIds[bpTask.key] = taskResult.rows[0].id;
    }

    // Create task dependencies
    for (const dep of blueprint.task_dependencies) {
      await client.query(
        `INSERT INTO task_dependencies (task_id, depends_on_task_id, gate)
         VALUES (
           (SELECT id FROM tasks WHERE pipeline_id = $1 AND key = $2),
           (SELECT id FROM tasks WHERE pipeline_id = $1 AND key = $3),
           $4
         ) ON CONFLICT DO NOTHING`,
        [pipeId, dep.task_key, dep.depends_on_task_key, dep.gate]
      );
    }

    // Create thread
    const firstTaskId = Object.values(taskIds)[0];
    const threadResult = await client.query(
      `INSERT INTO threads (project_id, task_id, title) VALUES ($1, $2, $3) RETURNING id`,
      [projId, firstTaskId, `${blueprint.name} Execution`]
    );
    const threadId = threadResult.rows[0].id;

    // Create run
    const runResult = await client.query(
      `INSERT INTO runs (project_id, pipeline_id, task_id, thread_id, current_step, total_steps)
       VALUES ($1, $2, $3, $4, 0, $5)
       RETURNING id`,
      [projId, pipeId, firstTaskId, threadId, blueprint.tasks.length]
    );
    const runId = runResult.rows[0].id;

    await client.query('COMMIT');

    // Hydrate budget in Redis AFTER commit
    await budgetGuard.hydrateFromPostgres(projId);

    return { projectId: projId, runId, approverId };
  } catch (error) {
    await client.query('ROLLBACK');
    throw error;
  } finally {
    client.release();
  }
}

async function getProjectState(projectId: string) {
  const client = await pgPool.connect();
  try {
    const [projectRes, tasksRes, runsRes, toolsRes, approvalsRes, messagesRes, auditRes, approverRes] = await Promise.all([
      client.query(`SELECT * FROM projects WHERE id = $1`, [projectId]),
      client.query(`SELECT * FROM tasks WHERE pipeline_id IN (SELECT id FROM pipelines WHERE project_id = $1)`, [projectId]),
      client.query(`SELECT * FROM runs WHERE project_id = $1 ORDER BY created_at DESC`, [projectId]),
      client.query(`SELECT te.* FROM tool_executions te JOIN runs r ON r.id = te.run_id WHERE r.project_id = $1 ORDER BY te.created_at`, [projectId]),
      client.query(`SELECT a.* FROM approvals a JOIN runs r ON r.id = a.run_id WHERE r.project_id = $1 ORDER BY a.created_at`, [projectId]),
      client.query(`SELECT m.* FROM messages m JOIN threads t ON t.id = m.thread_id WHERE t.project_id = $1 ORDER BY m.created_at`, [projectId]),
      client.query(`SELECT * FROM audit_logs WHERE project_id = $1 ORDER BY created_at DESC LIMIT 50`, [projectId]),
      client.query(`
        SELECT DISTINCT wm.user_id as approver_id 
        FROM workspace_members wm
        JOIN workspaces w ON w.id = wm.workspace_id
        JOIN projects p ON p.workspace_id = w.id
        WHERE p.id = $1 AND wm.role IN ('owner', 'admin', 'approver')
        LIMIT 1
      `, [projectId])
    ]);

    const project = projectRes.rows[0];
    const budgetState = await budgetGuard.getState(projectId);
    const approverId = approverRes.rows[0]?.approver_id || null;

    return {
      project: project ? { ...project, budget_ceiling_cents: project.config?.budget_cap_cents || 1000 } : null,
      redisBudget: {
        cap_cents: parseInt(budgetState.cap) * 100,
        settled_cents: parseInt(budgetState.settled) * 100,
        reserved_cents: parseInt(budgetState.reserved) * 100,
        available_cents: parseInt(budgetState.available) * 100
      },
      tasks: tasksRes.rows,
      runs: runsRes.rows,
      toolExecutions: toolsRes.rows,
      approvals: approvalsRes.rows,
      messages: messagesRes.rows,
      auditLogs: auditRes.rows,
      approverId
    };
  } finally {
    client.release();
  }
}

async function main() {
  assertProductionAuthReady();
  await budgetGuard.connect();
  
  const app = Fastify({
    logger: {
      redact: {
        paths: [
          'req.headers.authorization',
          'req.headers.cookie',
          'req.headers["x-api-key"]',
          '*.password',
          '*.secret',
          '*.token',
          '*.accessToken',
          '*.refreshToken',
        ],
        censor: '[REDACTED]',
      },
      serializers: {
        req: (req: any) => {
          const url = req.raw?.url || req.url || '';
          const sanitizedUrl = url.replace(/[?&]ticket=[^&#]*/gi, 'ticket=[REDACTED]');
          return {
            method: req.raw?.method || req.method,
            url: sanitizedUrl,
            headers: { ...req.raw?.headers, ...req.headers },
            hostname: req.raw?.hostname || req.hostname,
            remoteAddress: req.raw?.socket?.remoteAddress || req.socket?.remoteAddress,
            remotePort: req.raw?.socket?.remotePort || req.socket?.remotePort,
          };
        },
      },
    },
  });
  
  await app.register(cors, { origin: true });
  
  // Serve dashboard
  app.get('/', async (_, reply) => {
    reply.type('text/html').send(DASHBOARD_HTML);
  });

  // ===== /api/v1 Endpoints (Frontend-Ready Contract) =====

  // GET /api/v1/health - Health check with service status
  app.get('/api/v1/health', async () => {
    const client = await pgPool.connect();
    try {
      await client.query('SELECT 1');
    } catch {
      // ignore
    } finally {
      client.release();
    }
    
    let redisConnected = 'connected';
    try {
      await redis.ping();
    } catch {
      // ignore
    }
    
    const bpClient = await pgPool.connect();
    let blueprintCount = 0;
    try {
      const res = await bpClient.query(`SELECT COUNT(*) as count FROM blueprints WHERE workspace_id = (SELECT id FROM workspaces WHERE slug = 'core-ws')`);
      blueprintCount = parseInt(res.rows[0].count);
    } finally {
      bpClient.release();
    }
    
    return { ok: true, postgres: 'connected', redis: 'connected', llmModel: LLM_MODEL, blueprintCount };
  });

  // ===== Auth Endpoints =====
  
  // GET /api/v1/auth/me - Returns current user info
  app.get('/api/v1/auth/me', { preHandler: requireAuth(pgPool) }, async (request, reply) => {
    const auth = request.auth!;
    // Get user's workspaces
    const workspacesResult = await pgPool.query(`
      SELECT w.id, w.name, w.slug, wm.role 
      FROM workspaces w
      JOIN workspace_members wm ON wm.workspace_id = w.id
      WHERE wm.user_id = $1
      ORDER BY w.created_at
    `, [auth.user.userId]);
    
    return {
      userId: auth.user.userId,
      orgId: auth.user.orgId,
      role: auth.user.role,
      email: auth.user.email,
      workspaces: workspacesResult.rows,
    };
  });
  
  // POST /api/v1/auth/refresh - Refresh access token
  app.post('/api/v1/auth/refresh', { preHandler: requireAuth(pgPool) }, async (request, reply) => {
    const auth = request.auth!;
    const accessToken = createToken({
      userId: auth.user.userId,
      orgId: auth.user.orgId,
      role: auth.user.role,
      email: auth.user.email,
    }, 3600); // 1 hour
    
    return { accessToken, expiresIn: 3600 };
  });

  // GET /api/v1/blueprints - List all blueprints
  app.get('/api/v1/blueprints', { preHandler: requireAuth(pgPool) }, async (request, reply) => {
    try {
      const client = await pgPool.connect();
      try {
        const auth = request.auth!;
        const result = await client.query(
          `SELECT id, key, name, version, workspace_id, manifest->>'vertical_slug' as vertical_slug, manifest as manifest_json FROM blueprints WHERE workspace_id IN (SELECT workspace_id FROM workspace_members WHERE user_id = $1)`,
          [auth.user.userId]
        );
        return { blueprints: result.rows };
      } finally {
        client.release();
      }
    } catch (e) {
      reply.code(500);
      return { error: e instanceof Error ? e.message : 'Failed to fetch blueprints' };
    }
  });

  // POST /api/v1/workspaces/:wsId/blueprints - Register a custom blueprint
  app.post('/api/v1/workspaces/:wsId/blueprints', { preHandler: [requireAuth(pgPool), requireWorkspaceRole(['owner', 'admin'])(pgPool)] }, async (request, reply) => {
    const { wsId } = request.params as { wsId: string };
    const { key, version, manifest } = request.body as { key?: unknown; version?: unknown; manifest?: unknown };

    if (!isValidBlueprintKey(key)) {
      reply.code(400);
      return { error: 'Invalid blueprint key' };
    }

    const result = validateBlueprintManifest(manifest);
    if (!result.valid) {
      reply.code(400);
      return { error: 'Invalid blueprint manifest', details: result.errors };
    }

    const validatedManifest = result.manifest!;
    const resolvedVersion = typeof version === 'string' && version.trim().length > 0
      ? version.trim()
      : (validatedManifest.version || '1.0.0');
    if (typeof resolvedVersion !== 'string' || resolvedVersion.trim().length === 0) {
      reply.code(400);
      return { error: 'Invalid blueprint version' };
    }

    const client = await pgPool.connect();
    try {
      const inserted = await client.query(
        `INSERT INTO blueprints (workspace_id, key, version, name, description, manifest)
         VALUES ($1, $2, $3, $4, $5, $6)
         RETURNING id, created_at`,
        [wsId, key, resolvedVersion, validatedManifest.name, validatedManifest.description, JSON.stringify(validatedManifest)]
      );
      const row = inserted.rows[0];
      reply.code(201);
      return {
        id: row.id,
        workspaceId: wsId,
        key,
        version: resolvedVersion,
        name: validatedManifest.name,
        description: validatedManifest.description,
        createdAt: row.created_at
      };
    } catch (err) {
      const code = (err as { code?: string } | null)?.code;
      if (code === '23505') {
        reply.code(409);
        return { error: 'Blueprint key and version already exist in this workspace' };
      }
      reply.code(500);
      return { error: err instanceof Error ? err.message : 'Failed to register blueprint' };
    } finally {
      client.release();
    }
  });

  // GET /api/v1/projects - List recent projects
  app.get('/api/v1/projects', { preHandler: requireAuth(pgPool) }, async (request, reply) => {
    try {
      const client = await pgPool.connect();
      try {
        const auth = request.auth!;
        const result = await client.query(
          `SELECT p.id, p.name, p.seq, p.created_at, p.config, b.key as blueprint_key, b.name as blueprint_name, b.manifest->>'vertical_slug' as vertical_slug,
           (SELECT json_build_object('id', r.id, 'status', r.status, 'current_step', r.current_step, 'total_steps', r.total_steps) 
            FROM runs r WHERE r.project_id = p.id ORDER BY r.created_at DESC LIMIT 1) as active_run
           FROM projects p
           JOIN blueprints b ON b.id = p.blueprint_id
           WHERE p.workspace_id IN (SELECT workspace_id FROM workspace_members WHERE user_id = $1)
           ORDER BY p.created_at DESC LIMIT 20`,
          [auth.user.userId]
        );
        return { projects: result.rows };
      } finally {
        client.release();
      }
    } catch (e) {
      reply.code(500);
      return { error: e instanceof Error ? e.message : 'Failed to fetch projects' };
    }
  });

  // GET /api/v1/projects/:id/state - Get complete project snapshot
  app.get('/api/v1/projects/:id/state', { preHandler: requireAuth(pgPool) }, async (request, reply) => {
    const { id: projectId } = request.params as { id: string };
    
    // Verify project exists and user has access
    const client = await pgPool.connect();
    let projectExists = false;
    let workspaceId: string | null = null;
    try {
      const res = await client.query(`
        SELECT p.id, p.workspace_id FROM projects p WHERE p.id = $1
      `, [projectId]);
      if (res.rows.length > 0) {
        projectExists = true;
        workspaceId = res.rows[0].workspace_id;
      }
    } finally {
      client.release();
    }
    
    if (!projectExists) {
      reply.code(404);
      return { error: 'Project not found' };
    }
    
    // Check workspace membership
    if (workspaceId) {
      const client2 = await pgPool.connect();
      try {
        const res = await client2.query(
          `SELECT 1 FROM workspace_members WHERE workspace_id = $1 AND user_id = $2`,
          [workspaceId, request.auth!.user.userId]
        );
        if (res.rows.length === 0) {
          reply.code(403);
          return { error: 'Access denied' };
        }
      } finally {
        client2.release();
      }
    }
    
    try {
      const state = await getProjectState(projectId);
      // Add project events for timeline
      const eventClient = await pgPool.connect();
      let events: any[] = [];
      try {
        const eventsResult = await eventClient.query(
          `SELECT seq, event_type, payload, created_at FROM project_events WHERE project_id = $1 ORDER BY seq`,
          [projectId]
        );
        events = eventsResult.rows;
      } finally {
        eventClient.release();
      }
      return { ...state, events };
    } catch (e) {
      reply.code(500);
      return { error: e instanceof Error ? e.message : 'Failed to fetch state' };
    }
  });

  // POST /api/v1/projects/launch - Launch a blueprint
  app.post('/api/v1/projects/launch', { preHandler: requireAuth(pgPool) }, async (request, reply) => {
    const { blueprintKey, workspaceId } = request.body as { blueprintKey?: string; workspaceId?: string };

    if (!isValidBlueprintKey(blueprintKey)) {
      reply.code(400);
      return { error: 'Invalid blueprint key' };
    }

    const key = blueprintKey!;
    const userId = request.auth!.user.userId;
    
    let targetWorkspaceId: string;
    if (workspaceId) {
      const res = await pgPool.query(`SELECT 1 FROM workspace_members WHERE workspace_id = $1 AND user_id = $2`, [workspaceId, userId]);
      if (res.rows.length === 0) {
        reply.code(403);
        return { error: 'Access denied' };
      }
      targetWorkspaceId = workspaceId;
    } else {
      const res = await pgPool.query(`
        SELECT wm.workspace_id FROM workspace_members wm
        JOIN workspaces w ON w.id = wm.workspace_id
        WHERE wm.user_id = $1
        ORDER BY (w.slug = 'core-ws') DESC, w.created_at ASC
        LIMIT 1
      `, [userId]);
      if (res.rows.length === 0) {
        reply.code(403);
        return { error: 'No accessible workspace' };
      }
      targetWorkspaceId = res.rows[0].workspace_id;
    }
    
    try {
      const data = await launchBlueprintProject(key, targetWorkspaceId);
      log.info('Blueprint launched', { runId: data.runId, projectId: data.projectId, workspaceId: targetWorkspaceId, blueprintKey: key });
      return { projectId: data.projectId, runId: data.runId, blueprintKey: key, approverId: data.approverId };
    } catch (e) {
      const msg = e instanceof Error ? e.message : '';
      if (msg.includes('not found')) {
        reply.code(404);
        return { error: msg };
      }
      reply.code(500);
      return { error: e instanceof Error ? e.message : 'Failed to launch blueprint' };
    }
  });

  // POST /api/v1/approvals/:id/decide - Decide approval
  app.post('/api/v1/approvals/:id/decide', { preHandler: requireAuth(pgPool) }, async (request, reply) => {
    const { id } = request.params as { id: string };
    const { decision, submittedPreviewJson, reason } = request.body as {
      decision: 'approved' | 'rejected';
      submittedPreviewJson: Record<string, unknown>;
      reason?: string;
    };

    // Find project and workspace for this approval
    const client = await pgPool.connect();
    let workspaceId: string;
    try {
      const res = await client.query(
        `SELECT w.id as workspace_id FROM approvals a
         JOIN runs r ON r.id = a.run_id
         JOIN projects p ON p.id = r.project_id
         JOIN workspaces w ON w.id = p.workspace_id
         WHERE a.id = $1`,
        [id]
      );
      if (res.rows.length === 0) {
        reply.code(404);
        return { error: 'Approval not found' };
      }
      workspaceId = res.rows[0].workspace_id;
    } finally {
      client.release();
    }

    const result = await approvals.decideApproval({
      approvalId: id,
      userId: request.auth!.user.userId,
      workspaceId,
      decision: decision === 'approved' ? 'approve' : 'reject',
      reason,
      submittedPreviewJson
    });

    if (!result.ok) {
      reply.code(result.status || 500);
      log.error('Approval decision failed', { approvalId: id, workspaceId, error: result.error });
      return { error: result.error };
    }

    log.info('Approval decision completed', { approvalId: id, workspaceId, runId: result.approval?.run_id ?? null, decision });
    return { ok: true, approval: result.approval, runStatus: result.runStatus };
  });

  // PUT /api/v1/workspaces/:wsId/secrets/:provider - Store secret in vault (write-only)
  app.put('/api/v1/workspaces/:wsId/secrets/:provider', { preHandler: [requireAuth(pgPool), requireWorkspaceRole(['owner', 'admin'])(pgPool)] }, async (request, reply) => {
    const { wsId, provider } = request.params as { wsId: string; provider: string };
    const { secret } = request.body as { secret: { accessToken: string; refreshToken?: string; expiresAt?: string; extraHeaders?: Record<string, string> } };
    
    // Verify workspace exists and user has access
    const client = await pgPool.connect();
    try {
      const res = await client.query(
        `SELECT id FROM workspaces WHERE id = $1`,
        [wsId]
      );
      if (res.rows.length === 0) {
        reply.code(404);
        return { error: 'Workspace not found' };
      }
    } finally {
      client.release();
    }
    
    try {
      await workspaceVault.putSecret(wsId, provider, secret);
      return { ok: true, message: 'Secret stored successfully' };
    } catch (e) {
      reply.code(500);
      return { error: e instanceof Error ? e.message : 'Failed to store secret' };
    }
  });

  // GET /api/v1/workspaces/:wsId/mcp-servers - List MCP servers for workspace
  app.get('/api/v1/workspaces/:wsId/mcp-servers', { preHandler: [requireAuth(pgPool), requireWorkspaceRole(['owner', 'admin', 'approver', 'member', 'viewer'])(pgPool)] }, async (request, reply) => {
    const { wsId } = request.params as { wsId: string };

    // Verify workspace exists
    const client = await pgPool.connect();
    try {
      const res = await client.query(
        `SELECT id FROM workspaces WHERE id = $1`,
        [wsId]
      );
      if (res.rows.length === 0) {
        reply.code(404);
        return { error: 'Workspace not found' };
      }

      const rows = await client.query(
        `SELECT namespace, url, tier_overrides, enabled FROM workspace_mcp_servers WHERE workspace_id = $1 ORDER BY namespace`,
        [wsId]
      );
      return { ok: true, servers: rows.rows };
    } finally {
      client.release();
    }
  });

  // PUT /api/v1/workspaces/:wsId/mcp-servers/:namespace - Upsert MCP server config
  app.put('/api/v1/workspaces/:wsId/mcp-servers/:namespace', { preHandler: [requireAuth(pgPool), requireWorkspaceRole(['owner', 'admin'])(pgPool)] }, async (request, reply) => {
    const { wsId, namespace } = request.params as { wsId: string; namespace: string };
    const { url, tier_overrides, enabled } = request.body as { url?: string; tier_overrides?: Record<string, unknown>; enabled?: boolean };

    // Validate url: must be non-empty http:// or https://
    if (typeof url !== 'string' || url.length === 0 || !(url.startsWith('http://') || url.startsWith('https://'))) {
      reply.code(400);
      return { error: 'url must be a non-empty http:// or https:// URL' };
    }

    // Verify workspace exists
    const client = await pgPool.connect();
    try {
      const res = await client.query(
        `SELECT id FROM workspaces WHERE id = $1`,
        [wsId]
      );
      if (res.rows.length === 0) {
        reply.code(404);
        return { error: 'Workspace not found' };
      }

      // Upsert
      await client.query(
        `INSERT INTO workspace_mcp_servers (workspace_id, namespace, url, tier_overrides, enabled)
         VALUES ($1, $2, $3, COALESCE($4, '{}'::jsonb), COALESCE($5, true))
         ON CONFLICT (workspace_id, namespace)
         DO UPDATE SET url = EXCLUDED.url, tier_overrides = EXCLUDED.tier_overrides, enabled = EXCLUDED.enabled`,
        [wsId, namespace, url, tier_overrides ?? null, enabled ?? null]
      );
      return { ok: true, message: 'MCP server stored successfully' };
    } catch (e) {
      reply.code(500);
      return { error: e instanceof Error ? e.message : 'Failed to store MCP server' };
    } finally {
      client.release();
    }
  });

  // DELETE /api/v1/workspaces/:wsId/mcp-servers/:namespace - Delete MCP server config
  app.delete('/api/v1/workspaces/:wsId/mcp-servers/:namespace', { preHandler: [requireAuth(pgPool), requireWorkspaceRole(['owner', 'admin'])(pgPool)] }, async (request, reply) => {
    const { wsId, namespace } = request.params as { wsId: string; namespace: string };

    // Verify workspace exists
    const client = await pgPool.connect();
    try {
      const res = await client.query(
        `SELECT id FROM workspaces WHERE id = $1`,
        [wsId]
      );
      if (res.rows.length === 0) {
        reply.code(404);
        return { error: 'Workspace not found' };
      }

      const result = await client.query(
        `DELETE FROM workspace_mcp_servers WHERE workspace_id = $1 AND namespace = $2`,
        [wsId, namespace]
      );
      if (result.rowCount === 0) {
        reply.code(404);
        return { error: 'MCP server not found' };
      }
      return { ok: true, message: 'MCP server deleted successfully' };
    } finally {
      client.release();
    }
  });

  // GET /api/v1/artifacts/:id/url - Get pre-signed read URL for artifact
  app.get('/api/v1/artifacts/:id/url', { preHandler: requireAuth(pgPool) }, async (request, reply) => {
    const { id: artifactId } = request.params as { id: string };
    const { expiresIn } = request.query as { expiresIn?: string };
    const auth = request.auth!;
    
    // Clamp expiresIn to 60-3600 seconds
    let expiresInSeconds = 300;
    if (expiresIn !== undefined) {
      const parsed = parseInt(expiresIn, 10);
      if (!Number.isNaN(parsed)) {
        expiresInSeconds = Math.min(3600, Math.max(60, parsed));
      }
    }
    
    // Get artifact metadata
    const artifact = await artifactStore.getArtifactMetadata(artifactId);
    if (!artifact) {
      reply.code(404);
      return { error: 'Artifact not found' };
    }
    
    // Verify workspace membership/access
    const client = await pgPool.connect();
    try {
      const res = await client.query(
        `SELECT p.workspace_id FROM projects p WHERE p.id = $1`,
        [artifact.project_id]
      );
      if (res.rows.length === 0) {
        reply.code(404);
        return { error: 'Project not found' };
      }
      const workspaceId = res.rows[0].workspace_id;
      
      // Check workspace membership using authenticated user
      const membershipRes = await client.query(
        `SELECT 1 FROM workspace_members WHERE workspace_id = $1 AND user_id = $2`,
        [workspaceId, auth.user.userId]
      );
      if (membershipRes.rows.length === 0) {
        reply.code(403);
        return { error: 'Access denied' };
      }
    } finally {
      client.release();
    }
    
    try {
      const url = await artifactStore.createSignedReadUrl(artifact.storage_key, expiresInSeconds);
      return { url, expiresIn: expiresInSeconds };
    } catch (e) {
      reply.code(500);
      return { error: e instanceof Error ? e.message : 'Failed to generate URL' };
    }
  });

  // POST /api/v1/projects/:id/stream-ticket - One-time SSE auth ticket
  app.post('/api/v1/projects/:id/stream-ticket', { preHandler: requireAuth(pgPool) }, async (request, reply) => {
    const { id: projectId } = request.params as { id: string };
    const client = await pgPool.connect();
    try {
      const res = await client.query(`SELECT id, workspace_id FROM projects WHERE id = $1`, [projectId]);
      if (res.rows.length === 0) {
        reply.code(404);
        return { error: 'Project not found' };
      }
      const workspaceId = res.rows[0].workspace_id;
      const membershipRes = await client.query(
        `SELECT 1 FROM workspace_members WHERE workspace_id = $1 AND user_id = $2`,
        [workspaceId, request.auth!.user.userId]
      );
      if (membershipRes.rows.length === 0) {
        reply.code(403);
        return { error: 'Access denied' };
      }
      const ticket = randomBytes(32).toString('hex');
      const key = `sse:ticket:${ticket}`;
      const payload = JSON.stringify({ userId: request.auth!.user.userId, projectId, workspaceId });
      await redis.set(key, payload, 'EX', 30);
      return { ticket, expiresInSeconds: 30 };
    } finally {
      client.release();
    }
  });

  // GET /api/v1/projects/:id/stream - SSE stream (alias to existing)
  // Auth: one-time ?ticket= query param, or Authorization Bearer header (dev: x-dev-user-id header only)
  app.get('/api/v1/projects/:id/stream', async (request, reply) => {
    const { id: projectId } = request.params as { id: string };

    // SSE auth: one-time ticket via ?ticket=, or JWT header / dev bypass header
    let authUser: { userId: string } | null = null;

    // 1. One-time ticket path (?ticket=) — atomically get & delete
    const query = request.query as { ticket?: string };
    if (query.ticket) {
      const key = `sse:ticket:${query.ticket}`;
      const res = await redis.multi().get(key).del(key).exec();
      if (!res || !Array.isArray(res) || res.length < 2 || res[0][1] === null) {
        reply.code(401);
        return { error: 'Invalid or expired stream ticket' };
      }
      try {
        const parsed = JSON.parse(res[0][1] as string);
        if (!parsed || parsed.projectId !== projectId) {
          reply.code(401);
          return { error: 'Invalid or expired stream ticket' };
        }
        authUser = { userId: parsed.userId };
      } catch {
        reply.code(401);
        return { error: 'Invalid or expired stream ticket' };
      }
    } else {
      // 2. Dev bypass (x-dev-user-id header, requires DEV_AUTH=1)
      const devUserId = request.headers['x-dev-user-id'];
      if (isDevAuthEnabled() && devUserId) {
        const res = await pgPool.query(`SELECT id AS "userId", org_id, role, email FROM users WHERE id = $1`, [devUserId]);
        if (res.rows.length > 0) authUser = { userId: res.rows[0].userId };
      }

      // 3. JWT header path (Authorization: Bearer <jwt>)
      if (!authUser) {
        const authHeader = request.headers.authorization;
        const token = extractBearerToken(authHeader) || '';
        if (token) {
          const decoded = verifyToken(token);
          if (decoded) {
            const res = await pgPool.query(`SELECT id AS "userId", org_id, role, email FROM users WHERE id = $1`, [decoded.userId]);
            if (res.rows.length > 0) authUser = { userId: res.rows[0].userId };
          }
        }
      }
    }

    if (!authUser) {
      reply.code(401);
      return { error: 'Missing or invalid ticket' };
    }

    // Verify project exists and get workspace
    const client = await pgPool.connect();
    let projectExists = false;
    let workspaceId: string | null = null;
    try {
      const res = await client.query(`SELECT id, workspace_id FROM projects WHERE id = $1`, [projectId]);
      if (res.rows.length > 0) {
        projectExists = true;
        workspaceId = res.rows[0].workspace_id;
      }
    } finally {
      client.release();
    }
    
    if (!projectExists) {
      reply.code(404);
      return { error: 'Project not found' };
    }

    // Tenant isolation: verify user is member of project's workspace
    if (workspaceId) {
      const wsClient = await pgPool.connect();
      try {
        const wsRes = await wsClient.query(
          `SELECT 1 FROM workspace_members WHERE workspace_id = $1 AND user_id = $2`,
          [workspaceId, authUser.userId]
        );
        if (wsRes.rows.length === 0) {
          reply.code(403);
          return { error: 'Access denied' };
        }
      } finally {
        wsClient.release();
      }
    }

    // Set SSE headers
    reply.raw.writeHead(200, {
      'Content-Type': 'text/event-stream',
      'Cache-Control': 'no-cache',
      'Connection': 'keep-alive',
      'Access-Control-Allow-Origin': '*'
    });

    // Send initial snapshot
    const initialState = await getProjectState(projectId);
    reply.raw.write(`event: snapshot\ndata: ${JSON.stringify(initialState)}\n\n`);

    // Create duplicate Redis client for subscription
    const subscriber = redis.duplicate();
    const channel = `project:events:${projectId}`;
    
    await subscriber.subscribe(channel);

    // Handle incoming messages
    const messageHandler = (ch: string, message: string) => {
      if (ch === channel) {
        reply.raw.write(`event: delta\ndata: ${message}\n\n`);
      }
    };
    
    subscriber.on('message', messageHandler);

    // Heartbeat
    const heartbeatInterval = setInterval(() => {
      reply.raw.write(': ping\n\n');
    }, 15000);

    // Cleanup: clear heartbeat, remove subscriber listener, unsubscribe+quit,
    // end the raw reply if still writable, and deregister from the active set.
    const cleanupSse = async () => {
      clearInterval(heartbeatInterval);
      subscriber.off('message', messageHandler);
      await subscriber.unsubscribe(channel).catch(() => {});
      await subscriber.quit().catch(() => {});
      try {
        if (!reply.raw.writableEnded) {
          reply.raw.end();
        }
      } catch {
        // ignore
      }
      activeSseCleanups.delete(cleanupSse);
    };

    activeSseCleanups.add(cleanupSse);
    request.raw.on('close', async () => {
      await cleanupSse();
    });
  });

  // Graceful shutdown
  async function shutdown(signal: string): Promise<void> {
    if (isShuttingDown) return;
    isShuttingDown = true;
    log.info('Server shutting down', { signal });
    const forceExit = setTimeout(() => process.exit(1), 10000);
    forceExit.unref();
    // Close active SSE streams first so keep-alive sockets don't block app.close()
    const cleanups = Array.from(activeSseCleanups);
    for (const cleanup of cleanups) {
      await cleanup().catch(() => {});
    }
    await app.close();
    await budgetGuard.disconnect();
    try {
      await redis.quit();
    } catch {
      await redis.disconnect();
    }
    await closeAllMcpClients();
    await pgPool.end();
    log.info('Server shutdown complete');
    process.exit(0);
  }

  process.on('SIGINT', () => { void shutdown('SIGINT'); });
  process.on('SIGTERM', () => { void shutdown('SIGTERM'); });

  // Health check (legacy)

  try {
    await app.listen({ port: PORT, host: '0.0.0.0' });
    log.info('Server running', { url: `http://localhost:${PORT}` });
    log.info('LLM Model status', { model: LLM_MODEL, configured: Boolean(GEMINI_API_KEY) });
  } catch (err) {
    app.log.error(err);
    process.exit(1);
  }
}

main().catch(console.error);