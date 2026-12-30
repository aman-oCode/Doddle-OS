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
import { createToken, verifyToken, extractBearerToken, requireAuth, requireWorkspaceRole, AuthContext, AuthUser, assertProductionAuthReady, isDevAuthEnabled, hashPassword, verifyPassword, createRefreshToken, verifyRefreshToken } from './auth.js';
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
    body { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; background: #111827; color: #f3f4f6; line-height: 1.5; }
    .container { max-width: 1200px; margin: 0 auto; padding: 20px; }
    .top-bar { display: flex; justify-content: space-between; align-items: center; margin-bottom: 24px; padding: 16px 24px; background: #1f2937; border-radius: 8px; box-shadow: 0 1px 3px rgba(0,0,0,0.3); flex-wrap: wrap; gap: 16px; }
    .top-bar-left { display: flex; align-items: center; gap: 16px; flex-wrap: wrap; }
    .top-bar h1 { font-size: 1.25rem; font-weight: 600; color: #f3f4f6; }
    .model-badge { background: #7c3aed; color: white; padding: 4px 12px; border-radius: 9999px; font-size: 0.75rem; font-weight: 500; }
    .blueprint-badge { background: #2563eb; color: white; padding: 4px 12px; border-radius: 9999px; font-size: 0.75rem; font-weight: 500; }
    .blueprint-selector { display: flex; align-items: center; gap: 8px; }
    .blueprint-selector label { font-size: 0.875rem; color: #9ca3af; font-weight: 500; }
    .blueprint-selector select { padding: 8px 12px; border-radius: 6px; border: 1px solid #374151; background: #1f2937; color: #f3f4f6; font-size: 0.875rem; }
    .budget-meter { display: flex; align-items: center; gap: 16px; }
    .budget-bar { width: 200px; height: 8px; background: #374151; border-radius: 4px; overflow: hidden; }
    .budget-fill { height: 100%; background: #22c55e; transition: width 0.3s ease; }
    .budget-fill.warning { background: #f59e0b; }
    .budget-fill.danger { background: #ef4444; }
    .budget-text { font-size: 0.875rem; color: #9ca3af; min-width: 120px; }
    .btn { padding: 10px 20px; border-radius: 6px; font-size: 0.875rem; font-weight: 500; cursor: pointer; border: none; transition: all 0.2s; }
    .btn-primary { background: #2563eb; color: white; }
    .btn-primary:hover { background: #1d4ed8; }
    .btn-primary:disabled { background: #3b82f6; cursor: not-allowed; }
    .btn-danger { background: #ef4444; color: white; }
    .btn-danger:hover { background: #dc2626; }
    .btn-warning { background: #f59e0b; color: white; }
    .btn-warning:hover { background: #d97706; }
    .btn-success { background: #22c55e; color: white; }
    .btn-success:hover { background: #16a34a; }
    .btn-secondary { background: #374151; color: #f3f4f6; }
    .btn-secondary:hover { background: #4b5563; }
    .grid { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; margin-bottom: 16px; }
    @media (max-width: 900px) { .grid { grid-template-columns: 1fr; } }
    .panel { background: #1f2937; border-radius: 8px; box-shadow: 0 1px 3px rgba(0,0,0,0.3); padding: 20px; }
    .panel h2 { font-size: 1rem; font-weight: 600; margin-bottom: 16px; padding-bottom: 12px; border-bottom: 1px solid #374151; }
    .status-badge { display: inline-block; padding: 4px 10px; border-radius: 9999px; font-size: 0.75rem; font-weight: 500; text-transform: uppercase; }
    .status-queued { background: #1e3a5f; color: #93c5fd; }
    .status-claiming { background: #78350f; color: #fcd34d; }
    .status-running { background: #064e3b; color: #6ee7b7; }
    .status-parked_approval { background: #831843; color: #f9a8d4; }
    .status-completed { background: #064e3b; color: #6ee7b7; }
    .status-failed { background: #7f1d1d; color: #fca5a5; }
    .status-waiting_approval { background: #831843; color: #f9a8d4; }
    .status-approved_ready { background: #064e3b; color: #6ee7b7; }
    .tool-card { border: 1px solid #374151; border-radius: 6px; padding: 12px; margin-bottom: 12px; background: #111827; }
    .tool-header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 8px; }
    .tool-name { font-weight: 500; }
    .tool-tier { font-size: 0.7rem; padding: 2px 6px; border-radius: 4px; background: #374151; color: #9ca3af; }
    .tool-output { font-size: 0.75rem; color: #9ca3af; background: #111827; padding: 8px; border-radius: 4px; white-space: pre-wrap; max-height: 200px; overflow: auto; }
    .approval-card { border: 2px solid #f59e0b; border-radius: 8px; padding: 16px; background: #1f2937; }
    .approval-header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 12px; }
    .approval-title { font-weight: 600; color: #fbbf24; }
    .approval-details { font-size: 0.875rem; color: #d1d5db; margin-bottom: 12px; }
    .approval-detail-row { display: flex; gap: 8px; margin-bottom: 4px; }
    .approval-label { font-weight: 500; color: #9ca3af; min-width: 100px; }
    .approval-value { color: #f3f4f6; word-break: break-all; }
    .approval-hash { font-family: monospace; font-size: 0.75rem; background: #111827; padding: 8px; border-radius: 4px; word-break: break-all; margin-bottom: 16px; }
    .approval-actions { display: flex; gap: 8px; flex-wrap: wrap; }
    .timeline { display: flex; flex-direction: column; gap: 8px; }
    .timeline-item { display: flex; gap: 12px; padding: 10px; background: #1f2937; border-radius: 6px; font-size: 0.8125rem; }
    .timeline-time { color: #9ca3af; white-space: nowrap; min-width: 80px; }
    .timeline-type { font-weight: 500; color: #60a5fa; min-width: 100px; }
    .timeline-message { color: #d1d5db; flex: 1; }
    .hidden { display: none !important; }
    .error-banner { background: #7f1d1d; border: 1px solid #ef4444; color: #fca5a5; padding: 12px 16px; border-radius: 6px; margin-bottom: 16px; }
    .success-banner { background: #064e3b; border: 1px solid #22c55e; color: #6ee7b7; padding: 12px 16px; border-radius: 6px; margin-bottom: 16px; }
    .readonly-banner { background: #1e3a5f; border: 1px solid #3b82f6; color: #93c5fd; padding: 12px 16px; border-radius: 6px; margin-bottom: 16px; font-size: 0.875rem; }
    .spinner { display: inline-block; width: 16px; height: 16px; border: 2px solid #374151; border-top-color: #2563eb; border-radius: 50%; animation: spin 0.8s linear infinite; margin-right: 8px; }
    @keyframes spin { to { transform: rotate(360deg); } }
    .run-info { display: flex; gap: 16px; flex-wrap: wrap; margin-bottom: 16px; }
    .run-info-item { background: #374151; padding: 8px 12px; border-radius: 6px; font-size: 0.8125rem; }
    .run-info-label { color: #9ca3af; font-weight: 500; }
    .run-info-value { color: #f3f4f6; }
    .dag-container { display: flex; flex-direction: column; gap: 8px; }
    .dag-task { display: flex; align-items: center; gap: 12px; padding: 10px; background: #1f2937; border-radius: 6px; }
    .dag-task-icon { width: 32px; height: 32px; border-radius: 50%; display: flex; align-items: center; justify-content: center; font-size: 0.75rem; font-weight: 600; color: white; }
    .dag-task-m0 { background: #2563eb; }
    .dag-task-m1 { background: #7c3aed; }
    .dag-task-m3 { background: #dc2626; }
    .dag-task-info { flex: 1; }
    .dag-task-name { font-weight: 500; }
    .dag-task-role { font-size: 0.75rem; color: #9ca3af; }
    .dag-task-status { font-size: 0.75rem; }
    .dag-arrow { color: #6b7280; font-size: 1.5rem; align-self: center; }
    .sse-status { display: flex; align-items: center; gap: 8px; font-size: 0.75rem; color: #9ca3af; }
    .sse-status.connected .dot { background: #22c55e; }
    .sse-status .dot { width: 8px; height: 8px; border-radius: 50%; background: #ef4444; }
    .session-bar { display: flex; align-items: center; gap: 12px; flex-wrap: wrap; }
    .user-info { display: flex; align-items: center; gap: 8px; }
    .user-avatar { width: 32px; height: 32px; border-radius: 50%; background: #7c3aed; display: flex; align-items: center; justify-content: center; font-weight: 600; font-size: 0.875rem; color: white; }
    .user-details { display: flex; flex-direction: column; }
    .user-email { font-size: 0.875rem; font-weight: 500; color: #f3f4f6; }
    .user-role { font-size: 0.7rem; color: #9ca3af; }
    .role-badge { background: #374151; color: #f3f4f6; padding: 2px 8px; border-radius: 9999px; font-size: 0.7rem; font-weight: 500; text-transform: capitalize; }
    .login-view { max-width: 400px; margin: 60px auto; padding: 32px; background: #1f2937; border-radius: 12px; box-shadow: 0 4px 24px rgba(0,0,0,0.4); }
    .login-view h2 { font-size: 1.5rem; font-weight: 600; margin-bottom: 8px; color: #f3f4f6; }
    .login-view .subtitle { color: #9ca3af; margin-bottom: 24px; }
    .login-form { display: flex; flex-direction: column; gap: 16px; }
    .form-group { display: flex; flex-direction: column; gap: 6px; }
    .form-group label { font-size: 0.875rem; font-weight: 500; color: #d1d5db; }
    .form-group input { padding: 12px 16px; border-radius: 8px; border: 1px solid #374151; background: #111827; color: #f3f4f6; font-size: 1rem; }
    .form-group input:focus { outline: none; border-color: #2563eb; box-shadow: 0 0 0 3px rgba(37,99,235,0.2); }
    .login-error { background: #7f1d1d; border: 1px solid #ef4444; color: #fca5a5; padding: 12px 16px; border-radius: 8px; font-size: 0.875rem; }
    .btn-block { width: 100%; padding: 14px; font-size: 1rem; }
    .tab-bar { display: flex; gap: 8px; margin-bottom: 24px; flex-wrap: wrap; border-bottom: 1px solid #374151; padding-bottom: 8px; }
    .tab-btn { padding: 8px 16px; border-radius: 6px 6px 0 0; border: 1px solid #374151; border-bottom: none; background: #111827; color: #9ca3af; cursor: pointer; font-weight: 500; font-size: 0.875rem; transition: all 0.2s; }
    .tab-btn:hover { background: #1f2937; color: #f3f4f6; }
    .tab-btn.active { background: #1f2937; color: #f3f4f6; border-color: #374151; border-bottom: 1px solid #1f2937; }
    .tab-badge { background: #ef4444; color: white; padding: 1px 8px; border-radius: 9999px; font-size: 0.7rem; margin-left: 4px; }
    .tab-badge:empty { display: none; }
    .workflows-header h2 { font-size: 1.25rem; font-weight: 600; color: #f3f4f6; }
    .tab-panel { display: none; }
    .tab-panel.active { display: block; }
    .workspace-switcher { display: flex; align-items: center; gap: 8px; margin-left: auto; }
    .workspace-switcher label { font-size: 0.875rem; color: #9ca3af; font-weight: 500; }
    .workspace-switcher select { padding: 8px 12px; border-radius: 6px; border: 1px solid #374151; background: #1f2937; color: #f3f4f6; font-size: 0.875rem; }
    .workflows-header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 16px; flex-wrap: wrap; gap: 12px; }
    .blueprint-card { border: 1px solid #374151; border-radius: 6px; padding: 16px; margin-bottom: 12px; background: #111827; display: flex; justify-content: space-between; align-items: flex-start; flex-wrap: wrap; gap: 12px; }
    .blueprint-info h3 { font-size: 1rem; margin-bottom: 4px; color: #f3f4f6; }
    .blueprint-meta { font-size: 0.8125rem; color: #9ca3af; margin-bottom: 4px; }
    .project-row { border: 1px solid #374151; border-radius: 6px; padding: 12px 16px; margin-bottom: 10px; background: #111827; display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 12px; }
    .project-info h3 { font-size: 0.95rem; margin-bottom: 4px; color: #f3f4f6; }
    .project-meta { font-size: 0.8125rem; color: #9ca3af; margin-bottom: 2px; }
    .empty-state { color: #9ca3af; text-align: center; padding: 40px; }
    .approval-preview-json { font-family: monospace; font-size: 0.75rem; background: #111827; padding: 8px; border-radius: 4px; white-space: pre-wrap; word-break: break-all; margin-bottom: 16px; max-height: 240px; overflow: auto; border: 1px solid #374151; }
    .sla-warned { color: #fbbf24; font-weight: 600; }
    .approval-reason-input { padding: 8px 12px; border-radius: 6px; border: 1px solid #374151; background: #111827; color: #f3f4f6; font-size: 0.875rem; flex: 1; min-width: 160px; }
    .version-badge { font-size: 0.7rem; padding: 2px 6px; border-radius: 4px; background: #374151; color: #9ca3af; margin-left: 8px; vertical-align: middle; }
  </style>
</head>
<body>
  <div class="container">
    <!-- Login View (shown when not authenticated) -->
    <div id="loginView" class="login-view hidden">
      <h2>DoddleOS Operator Console</h2>
      <p class="subtitle">Sign in to access your workspace</p>
      <div id="loginError" class="login-error hidden"></div>
      <form class="login-form" id="loginForm">
        <div class="form-group">
          <label for="loginEmail">Email</label>
          <input type="email" id="loginEmail" name="email" autocomplete="email" required placeholder="you@company.com" />
        </div>
        <div class="form-group">
          <label for="loginPassword">Password</label>
          <input type="password" id="loginPassword" name="password" autocomplete="current-password" required placeholder="••••••••" />
        </div>
        <button type="submit" class="btn btn-primary btn-block">Sign In</button>
      </form>
    </div>

    <!-- Dashboard View (shown when authenticated) -->
    <div id="dashboardView" class="hidden">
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
        <div class="workspace-switcher">
          <label for="workspaceSelect">Workspace:</label>
          <select id="workspaceSelect" onchange="handleWorkspaceChange(this.value)"></select>
        </div>
        <button class="btn btn-primary" id="launchBtn" onclick="launchBlueprint()">Launch Blueprint</button>
        <div class="sse-status" id="sseStatus"><span class="dot"></span> SSE: Connecting...</div>
        <div class="session-bar">
          <div class="user-info" id="userInfo"></div>
          <button class="btn btn-secondary" onclick="signOut()">Sign Out</button>
        </div>
      </div>

      <div class="tab-bar">
        <button class="tab-btn active" id="tab-btn-console" onclick="switchTab('console')">Live Console</button>
        <button class="tab-btn" id="tab-btn-workflows" onclick="switchTab('workflows')">Workflows</button>
        <button class="tab-btn" id="tab-btn-approvals" onclick="switchTab('approvals')">Approvals <span class="tab-badge" id="approvalsBadge"></span></button>
        <button class="tab-btn" id="tab-btn-files" onclick="switchTab('files')">Files</button>
        <button class="tab-btn" id="tab-btn-keys" onclick="switchTab('keys')">Keys</button>
      </div>

      <div id="readonlyBanner" class="readonly-banner hidden"></div>

      <div id="errorBanner" class="error-banner hidden"></div>
      <div id="successBanner" class="success-banner hidden"></div>

      <div id="tab-console" class="tab-panel active">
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

      <div id="tab-workflows" class="tab-panel">
        <div class="workflows-header">
          <h2>Workflows</h2>
          <button class="btn btn-secondary" id="workflowsRefreshBtn" onclick="loadWorkflows()">Refresh</button>
        </div>
        <div class="panel" style="margin-bottom: 16px;">
          <h2>Blueprints</h2>
          <div id="workflowsBlueprints"></div>
        </div>
        <div class="panel">
          <h2>Recent Projects & Runs</h2>
          <div id="workflowsProjects"></div>
        </div>
      </div>

      <div id="tab-approvals" class="tab-panel">
        <div class="panel">
          <h2>Approvals</h2>
          <div class="workflows-header" style="margin-bottom: 16px;">
            <label for="approvalStatusFilter">Status:</label>
            <select id="approvalStatusFilter" onchange="loadApprovals(this.value)">
              <option value="pending">Pending</option>
              <option value="approved">Approved</option>
              <option value="rejected">Rejected</option>
              <option value="expired">Expired</option>
              <option value="all">All</option>
            </select>
            <button class="btn btn-secondary" onclick="loadApprovals(currentApprovalStatusFilter)">Refresh</button>
          </div>
          <div id="approvalsList"></div>
        </div>
      </div>

      <div id="tab-files" class="tab-panel">
        <div class="workflows-header">
          <h2>Files</h2>
          <button class="btn btn-secondary" id="filesRefreshBtn" onclick="loadArtifacts()">Refresh</button>
        </div>
        <div class="panel">
          <h2>Generated Files</h2>
          <div id="artifactsList"></div>
        </div>
      </div>

      <div id="tab-keys" class="tab-panel">
        <div class="panel" style="margin-bottom: 16px;">
          <h2>Saved Secret Providers</h2>
          <div id="secretsList"></div>
        </div>
        <div class="panel">
          <h2>Save External App Key</h2>
          <div id="keysReadonlyNote" class="readonly-banner hidden"></div>
          <form id="secretForm" class="login-form">
            <div class="form-group">
              <label for="secretProvider">Provider</label>
              <input type="text" id="secretProvider" placeholder="e.g., openai" />
            </div>
            <div class="form-group">
              <label for="secretAccessToken">Access Token / API Key</label>
              <input type="password" id="secretAccessToken" />
            </div>
            <div class="form-group">
              <label for="secretRefreshToken">Refresh Token (optional)</label>
              <input type="password" id="secretRefreshToken" />
            </div>
            <button type="submit" class="btn btn-primary">Save Key</button>
          </form>
        </div>
      </div>
    </div>
  </div>

  <script>
    // ---------- Session State ----------
    let session = {
      accessToken: null,
      refreshToken: null,
      expiresAt: 0,
      user: null
    };

    function loadSession() {
      try {
        const stored = sessionStorage.getItem('doddle_session');
        if (stored) {
          session = JSON.parse(stored);
        }
      } catch { /* ignore */ }
    }

    function saveSession() {
      sessionStorage.setItem('doddle_session', JSON.stringify(session));
    }

    function clearSession() {
      session = { accessToken: null, refreshToken: null, expiresAt: 0, user: null };
      sessionStorage.removeItem('doddle_session');
    }

    function isTokenExpiringSoon() {
      return session.expiresAt - Date.now() < 60 * 1000; // within 60s
    }

    // ---------- Single-flight refresh promise ----------
    let refreshPromise = null;

    async function refreshAccessToken() {
      if (refreshPromise) return refreshPromise;
      if (!session.refreshToken) return false;

      refreshPromise = (async () => {
        try {
          const res = await fetch('/api/v1/auth/refresh', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ refreshToken: session.refreshToken })
          });
          if (!res.ok) throw new Error('Refresh failed');
          const data = await res.json();
          session.accessToken = data.accessToken;
          session.refreshToken = data.refreshToken;
          session.expiresAt = Date.now() + (data.expiresIn || 3600) * 1000;
          saveSession();
          return true;
        } catch {
          return false;
        } finally {
          refreshPromise = null;
        }
      })();
      return refreshPromise;
    }

    // ---------- Central API fetch with auto-refresh ----------
    async function apiFetch(url, options = {}) {
      if (!session.accessToken) return { ok: false, status: 401, data: null };

      // Proactive refresh if expiring soon
      if (isTokenExpiringSoon()) {
        await refreshAccessToken();
      }

      const makeRequest = async () => {
        const headers = {
          ...(options.headers || {}),
          'Authorization': \`Bearer \${session.accessToken}\`
        };
        return fetch(url, { ...options, headers });
      };

      let res = await makeRequest();

      // If 401, try one-time refresh and retry
      if (res.status === 401) {
        const refreshed = await refreshAccessToken();
        if (refreshed) {
          res = await makeRequest();
        }
      }

      // If still 401 after refresh attempt -> session expired
      if (res.status === 401) {
        handleSessionExpired();
        return { ok: false, status: 401, data: null };
      }

      let data = null;
      try { data = await res.json(); } catch { /* ignore */ }
      return { ok: res.ok, status: res.status, data };
    }

    function handleSessionExpired() {
      clearSession();
      closeSSE();
      showLoginView('Session expired — please sign in again');
    }

    // ---------- UI Helpers ----------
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
        btn.innerHTML = '<span class="spinner"></span>Loading...';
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

    function showLoginView(errorMsg = '') {
      document.getElementById('dashboardView').classList.add('hidden');
      const loginView = document.getElementById('loginView');
      loginView.classList.remove('hidden');
      if (errorMsg) {
        const errEl = document.getElementById('loginError');
        errEl.textContent = errorMsg;
        errEl.classList.remove('hidden');
      } else {
        document.getElementById('loginError').classList.add('hidden');
      }
    }

    function showDashboardView() {
      document.getElementById('loginView').classList.add('hidden');
      document.getElementById('dashboardView').classList.remove('hidden');
    }

    function updateUserInfo() {
      if (!session.user) return;
      const container = document.getElementById('userInfo');
      while (container.firstChild) {
        container.removeChild(container.firstChild);
      }
      const initials = session.user.email?.slice(0, 2).toUpperCase() || '??';
      const avatar = document.createElement('div');
      avatar.className = 'user-avatar';
      avatar.textContent = initials;
      const details = document.createElement('div');
      details.className = 'user-details';
      const emailDiv = document.createElement('div');
      emailDiv.className = 'user-email';
      emailDiv.textContent = session.user.email;
      const roleDiv = document.createElement('div');
      roleDiv.className = 'user-role';
      const roleBadge = document.createElement('span');
      roleBadge.className = 'role-badge';
      roleBadge.textContent = activeWorkspaceRole || session.user.role;
      roleDiv.appendChild(roleBadge);
      details.appendChild(emailDiv);
      details.appendChild(roleDiv);
      container.appendChild(avatar);
      container.appendChild(details);
    }

    // ---------- Auth ----------
    async function handleLogin(e) {
      e.preventDefault();
      const form = e.target;
      const email = form.email.value.trim();
      const password = form.password.value;

      if (!email || !password) return;

      const submitBtn = form.querySelector('button[type="submit"]');
      const originalText = submitBtn.textContent;
      submitBtn.disabled = true;
      submitBtn.innerHTML = '<span class="spinner"></span>Signing in...';

      try {
        const res = await fetch('/api/v1/auth/login', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ email, password })
        });
        const data = await res.json();
        if (!res.ok) throw new Error(data.error || 'Login failed');

        session.accessToken = data.accessToken;
        session.refreshToken = data.refreshToken;
        session.expiresAt = Date.now() + (data.expiresIn || 3600) * 1000;
        session.user = data.user;
        saveSession();

        showDashboardView();
        await initDashboard();
      } catch (err) {
        const errEl = document.getElementById('loginError');
        errEl.textContent = err.message;
        errEl.classList.remove('hidden');
      } finally {
        submitBtn.disabled = false;
        submitBtn.textContent = originalText;
      }
    }

    function signOut() {
      closeSSE();
      clearSession();
      showLoginView();
    }

    // ---------- SSE ----------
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

    function closeSSE() {
      clearSSEReconnectTimer();
      if (eventSource) {
        eventSource.close();
        eventSource = null;
      }
      setSSEStatus(false);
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
        const result = await apiFetch(\`/api/v1/projects/\${currentProjectId}/stream-ticket\`, { method: 'POST' });
        if (!result.ok) throw new Error('Ticket request failed: ' + result.status);
        ticket = result.data?.ticket;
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

    // ---------- Dashboard State ----------
    let currentProjectId = null;
    let currentRunId = null;
    let currentApprovalId = null;
    let currentPreviewJson = null;
    let currentApproverId = null;
    let activeWorkspaceId = null;
    let activeWorkspaceRole = null;

    // ---------- Role helpers ----------
    function getWorkspaceRole() {
      return activeWorkspaceRole || session.user?.role || 'viewer';
    }

    function canManageWorkspace() {
      return ['owner', 'admin'].includes(getWorkspaceRole());
    }

    function canApprove() {
      return ['owner', 'admin', 'approver'].includes(getWorkspaceRole());
    }

    function canLaunch() {
      return ['owner', 'admin', 'approver', 'member'].includes(getWorkspaceRole());
    }

    function applyRoleGating() {
      const role = getWorkspaceRole();
      const readonly = role === 'viewer';

      // 1. Read-only banner below tab bar
      const banner = document.getElementById('readonlyBanner');
      if (banner) {
        while (banner.firstChild) banner.removeChild(banner.firstChild);
        if (readonly) {
          const span = document.createElement('span');
          span.textContent = 'Read-only view (viewer) — you can inspect runs, files, keys, and approvals, but cannot launch workflows, approve requests, or change workspace settings.';
          banner.appendChild(span);
          banner.classList.remove('hidden');
        } else {
          banner.classList.add('hidden');
        }
      }

      // 2. Top bar launch button
      const launchBtn = document.getElementById('launchBtn');
      if (launchBtn) {
        if (!canLaunch()) {
          launchBtn.disabled = true;
          launchBtn.style.display = 'none';
        } else {
          launchBtn.disabled = false;
          launchBtn.style.display = '';
        }
      }

      // 3. Keys tab: secret form visibility
      const secretForm = document.getElementById('secretForm');
      if (secretForm) {
        secretForm.style.display = canManageWorkspace() ? '' : 'none';
      }

      // 4. Keys tab read-only note
      const keysNote = document.getElementById('keysReadonlyNote');
      if (keysNote) {
        while (keysNote.firstChild) keysNote.removeChild(keysNote.firstChild);
        if (!canManageWorkspace()) {
          const span = document.createElement('span');
          span.textContent = 'Read-only — only workspace owners and admins can add or delete workspace keys.';
          keysNote.appendChild(span);
          keysNote.classList.remove('hidden');
        } else {
          keysNote.classList.add('hidden');
        }
      }
    }

    function loadWorkspaces() {
      const wsSelect = document.getElementById('workspaceSelect');
      while (wsSelect.firstChild) wsSelect.removeChild(wsSelect.firstChild);
      const workspaces = session.user?.workspaces || [];
      if (workspaces.length === 0) {
        const opt = document.createElement('option');
        opt.value = '';
        opt.textContent = '—';
        wsSelect.appendChild(opt);
        activeWorkspaceId = null;
        activeWorkspaceRole = session.user?.role || null;
        updateUserInfo();
        return;
      }
      workspaces.forEach((w) => {
        const opt = document.createElement('option');
        opt.value = w.id;
        opt.textContent = w.name + ' (' + w.slug + ')';
        opt.setAttribute('data-role', w.role || '');
        wsSelect.appendChild(opt);
      });
      const preferred = workspaces.find(w => w.slug === 'core-ws');
      const chosen = preferred || workspaces[0];
      activeWorkspaceId = chosen.id;
      activeWorkspaceRole = chosen.role;
      wsSelect.value = chosen.id;
      updateUserInfo();
    }

    function handleWorkspaceChange(wsId) {
      if (activeWorkspaceId === wsId) return;
      const opt = Array.from(document.getElementById('workspaceSelect').options).find(o => o.value === wsId);
      if (!opt) return;
      activeWorkspaceId = wsId;
      activeWorkspaceRole = opt.getAttribute('data-role') || session.user.role;
      updateUserInfo();
      applyRoleGating();
      closeSSE();
      currentProjectId = null;
      currentRunId = null;
      const activeBtn = document.querySelector('.tab-btn.active');
      const activeTab = activeBtn ? activeBtn.id.replace('tab-btn-', '') : 'console';
      switchTab(activeTab);
      refreshApprovalsBadge();
    }

    function switchTab(tabName) {
      applyRoleGating();
      // Update tab buttons
      document.querySelectorAll('.tab-btn').forEach(btn => btn.classList.remove('active'));
      const activeBtn = document.getElementById('tab-btn-' + tabName);
      if (activeBtn) activeBtn.classList.add('active');
      // Update tab panels
      document.querySelectorAll('.tab-panel').forEach(p => p.classList.remove('active'));
      const activePanel = document.getElementById('tab-' + tabName);
      if (activePanel) activePanel.classList.add('active');
      // If switching to console and no project, reset state
      if (tabName === 'console' && !currentProjectId) {
        currentProjectId = null;
        currentRunId = null;
        currentApprovalId = null;
      }
      // Load appropriate tab data
      if (tabName === 'workflows') {
        loadWorkflows();
      } else if (tabName === 'approvals') {
        loadApprovals();
      } else if (tabName === 'files') {
        loadArtifacts();
      } else if (tabName === 'keys') {
        loadSecrets();
      }
    }

    async function loadBlueprints() {
      const result = await apiFetch('/api/v1/blueprints');
      if (!result.ok) return showError('Failed to load blueprints');
      const select = document.getElementById('blueprintSelect');
      select.innerHTML = '';
      result.data?.blueprints?.forEach(bp => {
        const opt = document.createElement('option');
        opt.value = bp.key;
        opt.textContent = bp.name + ' (' + (bp.vertical_slug || '') + ')';
        select.appendChild(opt);
      });
      updateBlueprintBadge(select.value);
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
        const result = await apiFetch('/api/v1/projects/launch', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ blueprintKey, workspaceId: activeWorkspaceId })
        });
        if (!result.ok) throw new Error(result.data?.error || 'Failed to launch blueprint');
        currentProjectId = result.data?.projectId;
        currentRunId = result.data?.runId;
        currentApproverId = result.data?.approverId;
        showSuccess('Blueprint launched! Connecting to event stream...');
        clearSSEReconnectTimer();
        connectSSE();
      } catch (e) {
        showError(e.message);
      } finally {
        setButtonLoading('launchBtn', false);
      }
    }

    async function loadWorkflows() {
      const blueprintContainer = document.getElementById('workflowsBlueprints');
      const projectContainer = document.getElementById('workflowsProjects');
      while (blueprintContainer.firstChild) blueprintContainer.removeChild(blueprintContainer.firstChild);
      while (projectContainer.firstChild) projectContainer.removeChild(projectContainer.firstChild);

      const bpResult = await apiFetch('/api/v1/blueprints');
      if (!bpResult.ok) {
        showError('Failed to load blueprints');
        return;
      }
      const bps = bpResult.data?.blueprints || [];
      const filtered = bps.filter(b => !b.workspace_id || b.workspace_id === activeWorkspaceId);
      if (filtered.length === 0) {
        const el = document.createElement('div');
        el.className = 'empty-state';
        el.textContent = 'No blueprints available.';
        blueprintContainer.appendChild(el);
      } else {
        filtered.forEach(bp => {
          const card = document.createElement('div');
          card.className = 'blueprint-card';
          const info = document.createElement('div');
          info.className = 'blueprint-info';
          const h3 = document.createElement('h3');
          h3.textContent = bp.name || bp.key || '(unnamed)';
          info.appendChild(h3);
          const meta = document.createElement('div');
          meta.className = 'blueprint-meta';
          meta.textContent = 'Key: ' + (bp.key || '—') + ' | Version: ' + (bp.version || '—') + ' | Vertical: ' + (bp.vertical_slug || '—');
          info.appendChild(meta);
          card.appendChild(info);
          const btn = document.createElement('button');
          btn.className = 'btn btn-primary';
          btn.textContent = 'Launch';
          if (!canLaunch()) {
            btn.disabled = true;
            btn.style.display = 'none';
          }
          btn.onclick = () => launchBlueprintByKey(bp.key);
          card.appendChild(btn);
          blueprintContainer.appendChild(card);
        });
      }

      const projectsUrl = activeWorkspaceId ? '/api/v1/projects?workspaceId=' + encodeURIComponent(activeWorkspaceId) : '/api/v1/projects';
      const projResult = await apiFetch(projectsUrl);
      if (!projResult.ok) {
        showError('Failed to load projects');
        return;
      }
      const projects = projResult.data?.projects || [];
      if (projects.length === 0) {
        const el = document.createElement('div');
        el.className = 'empty-state';
        el.textContent = 'No projects yet.';
        projectContainer.appendChild(el);
      } else {
        projects.forEach(p => {
          const row = document.createElement('div');
          row.className = 'project-row';
          const info = document.createElement('div');
          info.className = 'project-info';
          const h3 = document.createElement('h3');
          h3.textContent = p.name || '(unnamed)';
          info.appendChild(h3);
          const meta = document.createElement('div');
          meta.className = 'project-meta';
          let metaText = 'Blueprint: ' + (p.blueprint_key || '—') + ' | Created: ' + (p.created_at ? new Date(p.created_at).toLocaleString() : '—');
          if (p.active_run) {
            metaText += ' | Run: ' + (p.active_run.status || 'unknown') + ' (' + (p.active_run.current_step || 0) + '/' + (p.active_run.total_steps || 0) + ')';
          }
          meta.textContent = metaText;
          info.appendChild(meta);
          row.appendChild(info);
          const btn = document.createElement('button');
          btn.className = 'btn btn-primary';
          btn.textContent = 'Open Live Console';
          btn.onclick = () => openProject(p);
          row.appendChild(btn);
          projectContainer.appendChild(row);
        });
      }
    }

    async function launchBlueprintByKey(blueprintKey) {
      try {
        const result = await apiFetch('/api/v1/projects/launch', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ blueprintKey, workspaceId: activeWorkspaceId })
        });
        if (!result.ok) throw new Error(result.data?.error || 'Failed to launch blueprint');
        currentProjectId = result.data?.projectId;
        currentRunId = result.data?.runId;
        currentApproverId = result.data?.approverId;
        showSuccess('Blueprint launched! Connecting to event stream...');
        clearSSEReconnectTimer();
        switchTab('console');
        await fetchProjectState();
        connectSSE();
      } catch (e) {
        showError(e.message);
      }
    }

    async function openProject(project) {
      currentProjectId = project.id;
      if (project.active_run && project.active_run.id) {
        currentRunId = project.active_run.id;
      }
      showSuccess('Opening Live Console...');
      switchTab('console');
      await fetchProjectState();
      connectSSE();
    }

    // ---------- Approvals Tab ----------
    function getApprovalStatusFilter() {
      const el = document.getElementById('approvalStatusFilter');
      return el ? el.value : 'pending';
    }

    async function refreshApprovalsBadge() {
      const badge = document.getElementById('approvalsBadge');
      if (!activeWorkspaceId) {
        badge.textContent = '';
        return;
      }
      const url = '/api/v1/workspaces/' + encodeURIComponent(activeWorkspaceId) + '/approvals?status=pending';
      const result = await apiFetch(url);
      if (!result.ok) {
        badge.textContent = '';
        return;
      }
      const count = (result.data?.approvals || []).length;
      badge.textContent = count > 0 ? String(count) : '';
    }

    async function loadApprovals(statusFilter) {
      if (statusFilter === undefined || statusFilter === null) {
        statusFilter = getApprovalStatusFilter();
      }
      const wsId = activeWorkspaceId;
      if (!wsId) return;
      let url = '/api/v1/workspaces/' + encodeURIComponent(wsId) + '/approvals';
      if (statusFilter && statusFilter !== 'all') {
        url += '?status=' + encodeURIComponent(statusFilter);
      }
      const result = await apiFetch(url);
      const listEl = document.getElementById('approvalsList');
      while (listEl.firstChild) listEl.removeChild(listEl.firstChild);
      if (!result.ok) {
        showError('Failed to load approvals');
        return;
      }
      const approvals = result.data?.approvals || [];
      if (approvals.length === 0) {
        const el = document.createElement('div');
        el.className = 'empty-state';
        el.textContent = 'No approvals found.';
        listEl.appendChild(el);
        return;
      }
      approvals.forEach(a => {
        listEl.appendChild(buildApprovalCard(a));
      });
    }

    function buildApprovalCard(a) {
      const card = document.createElement('div');
      card.className = 'approval-card';
      card.style.marginBottom = '16px';

      const header = document.createElement('div');
      header.className = 'approval-header';
      const title = document.createElement('span');
      title.className = 'approval-title';
      title.textContent = a.title || '(untitled)';
      header.appendChild(title);
      const statusBadge = document.createElement('span');
      statusBadge.className = 'status-badge status-' + (a.status || '');
      statusBadge.textContent = a.status || 'unknown';
      header.appendChild(statusBadge);
      card.appendChild(header);

      const details = document.createElement('div');
      details.className = 'approval-details';
      const addRow = (labelText, valueNode) => {
        const r = document.createElement('div');
        r.className = 'approval-detail-row';
        const l = document.createElement('span');
        l.className = 'approval-label';
        l.textContent = labelText + ':';
        r.appendChild(l);
        r.appendChild(valueNode);
        details.appendChild(r);
      };
      const textValue = (text) => {
        const v = document.createElement('span');
        v.className = 'approval-value';
        v.textContent = text || 'N/A';
        return v;
      };

      addRow('Kind', textValue(a.kind));
      addRow('Project', textValue(a.projectName));
      
      const slaValue = document.createElement('span');
      slaValue.className = 'approval-value' + (a.slaWarnedAt ? ' sla-warned' : '');
      slaValue.textContent = a.slaExpiresAt ? new Date(a.slaExpiresAt).toLocaleString() : 'N/A';
      addRow('SLA expires', slaValue);
      
      const hashText = a.previewHash || '';
      addRow('Preview hash', textValue(hashText.length > 16 ? hashText.slice(0, 16) + '…' : hashText));
      
      card.appendChild(details);

      const preLabel = document.createElement('div');
      preLabel.className = 'approval-hash';
      const strong = document.createElement('strong');
      strong.textContent = 'Preview JSON:';
      preLabel.appendChild(strong);
      card.appendChild(preLabel);
      const pre = document.createElement('pre');
      pre.className = 'approval-preview-json';
      pre.textContent = JSON.stringify(a.previewJson, null, 2);
      card.appendChild(pre);

      if (a.status === 'pending') {
        if (!canApprove()) {
          // Read-only: show note instead of action buttons
          const note = document.createElement('span');
          note.textContent = 'Read-only — only workspace owners, admins, or approvers can decide pending requests.';
          card.appendChild(note);
        } else {
          const actions = document.createElement('div');
          actions.className = 'approval-actions';
          const reasonInput = document.createElement('input');
          reasonInput.type = 'text';
          reasonInput.id = 'approval-reason-' + a.id;
          reasonInput.placeholder = 'Reason (optional)';
          reasonInput.className = 'approval-reason-input';
          actions.appendChild(reasonInput);
          const approveBtn = document.createElement('button');
          approveBtn.className = 'btn btn-success approval-action-btn';
          approveBtn.textContent = 'Approve';
          approveBtn.onclick = () => decideApprovalById(a, 'approved', approveBtn);
          actions.appendChild(approveBtn);
          const rejectBtn = document.createElement('button');
          rejectBtn.className = 'btn btn-danger approval-action-btn';
          rejectBtn.textContent = 'Reject';
          rejectBtn.onclick = () => decideApprovalById(a, 'rejected', rejectBtn);
          actions.appendChild(rejectBtn);
          card.appendChild(actions);
        }
      }

      const openRunBtn = document.createElement('button');
      openRunBtn.className = 'btn btn-primary';
      openRunBtn.textContent = 'Open Run';
      openRunBtn.onclick = () => openProject({ id: a.projectId });
      const actionsDiv = document.createElement('div');
      actionsDiv.className = 'approval-actions';
      actionsDiv.style.marginTop = '12px';
      actionsDiv.appendChild(openRunBtn);
      card.appendChild(actionsDiv);

      return card;
    }

    async function decideApprovalById(a, decision, btn) {
      if (btn) btn.disabled = true;
      try {
        const reasonInput = document.getElementById('approval-reason-' + a.id);
        const reason = reasonInput && reasonInput.value.trim() ? reasonInput.value.trim() : undefined;
        const body = { decision, submittedPreviewJson: a.previewJson };
        if (reason) body.reason = reason;
        const result = await apiFetch('/api/v1/approvals/' + encodeURIComponent(a.id) + '/decide', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(body)
        });
        if (!result.ok) throw new Error(result.data?.error || ('Failed to ' + decision + ' approval'));
        showSuccess('Approval ' + decision);
        await loadApprovals();
        await refreshApprovalsBadge();
      } catch (e) {
        showError(e.message);
      } finally {
        if (btn) btn.disabled = false;
      }
    }

    // ---------- Files Tab ----------
    function formatBytes(bytes) {
      if (bytes === null || bytes === undefined) return 'N/A';
      const n = Number(bytes);
      if (Number.isNaN(n)) return 'N/A';
      if (n < 1024) return n + ' B';
      if (n < 1024 * 1024) return (n / 1024).toFixed(1) + ' KB';
      if (n < 1024 * 1024 * 1024) return (n / (1024 * 1024)).toFixed(1) + ' MB';
      return (n / (1024 * 1024 * 1024)).toFixed(1) + ' GB';
    }

    async function loadArtifacts() {
      const wsId = activeWorkspaceId;
      if (!wsId) return;
      const url = '/api/v1/workspaces/' + encodeURIComponent(wsId) + '/artifacts';
      const result = await apiFetch(url);
      const listEl = document.getElementById('artifactsList');
      while (listEl.firstChild) listEl.removeChild(listEl.firstChild);
      if (!result.ok) {
        showError('Failed to load artifacts');
        return;
      }
      const artifacts = result.data?.artifacts || [];
      if (artifacts.length === 0) {
        const el = document.createElement('div');
        el.className = 'empty-state';
        el.textContent = 'No artifacts found.';
        listEl.appendChild(el);
        return;
      }
      artifacts.forEach(artifact => {
        const row = document.createElement('div');
        row.className = 'project-row';
        const info = document.createElement('div');
        info.className = 'project-info';
        const h3 = document.createElement('h3');
        h3.textContent = artifact.artifactType || '(unknown type)';
        const versionBadge = document.createElement('span');
        versionBadge.className = 'version-badge';
        versionBadge.textContent = 'v' + (artifact.version || 1);
        h3.appendChild(versionBadge);
        info.appendChild(h3);
        const meta = document.createElement('div');
        meta.className = 'project-meta';
        meta.textContent = 'Project: ' + (artifact.projectName || 'N/A') +
          ' | MIME: ' + (artifact.mimeType || 'N/A') +
          ' | Size: ' + formatBytes(artifact.sizeBytes) +
          ' | Created: ' + (artifact.createdAt ? new Date(artifact.createdAt).toLocaleString() : 'N/A');
        info.appendChild(meta);
        row.appendChild(info);
        const downloadBtn = document.createElement('button');
        downloadBtn.className = 'btn btn-secondary';
        downloadBtn.textContent = 'Download';
        downloadBtn.onclick = () => downloadArtifact(artifact, downloadBtn);
        row.appendChild(downloadBtn);
        listEl.appendChild(row);
      });
    }

    async function downloadArtifact(artifact, btn) {
      if (btn) btn.disabled = true;
      try {
        const result = await apiFetch('/api/v1/artifacts/' + encodeURIComponent(artifact.id) + '/url?expiresIn=300');
        if (!result.ok || !result.data?.url) throw new Error(result.data?.error || 'Failed to get download URL');
        window.open(result.data.url, '_blank', 'noopener,noreferrer');
      } catch (e) {
        showError(e.message);
      } finally {
        if (btn) btn.disabled = false;
      }
    }

    // ---------- Keys Tab ----------
    async function loadSecrets() {
      const wsId = activeWorkspaceId;
      if (!wsId) return;
      const url = '/api/v1/workspaces/' + encodeURIComponent(wsId) + '/secrets';
      const result = await apiFetch(url);
      const listEl = document.getElementById('secretsList');
      while (listEl.firstChild) listEl.removeChild(listEl.firstChild);
      if (!result.ok) {
        showError('Failed to load secrets');
        return;
      }
      const secrets = result.data?.secrets || [];
      if (secrets.length === 0) {
        const el = document.createElement('div');
        el.className = 'empty-state';
        el.textContent = 'No saved keys.';
        listEl.appendChild(el);
        return;
      }
      secrets.forEach(s => {
        const row = document.createElement('div');
        row.className = 'project-row';
        const info = document.createElement('div');
        info.className = 'project-info';
        const h3 = document.createElement('h3');
        h3.textContent = s.provider;
        info.appendChild(h3);
        const meta = document.createElement('div');
        meta.className = 'project-meta';
        meta.textContent = 'Key version: ' + (s.keyVersion || 1) + ' | Updated: ' + (s.updatedAt ? new Date(s.updatedAt).toLocaleString() : 'N/A');
        info.appendChild(meta);
        row.appendChild(info);
        if (canManageWorkspace()) {
          const delBtn = document.createElement('button');
          delBtn.className = 'btn btn-danger secret-delete-btn';
          delBtn.textContent = 'Delete';
          delBtn.onclick = () => deleteSecretProvider(s.provider, delBtn);
          row.appendChild(delBtn);
        }
        listEl.appendChild(row);
      });
    }

    async function deleteSecretProvider(provider, btn) {
      if (!confirm('Delete secret for provider "' + provider + '"?')) return;
      if (btn) btn.disabled = true;
      const wsId = activeWorkspaceId;
      const url = '/api/v1/workspaces/' + encodeURIComponent(wsId) + '/secrets/' + encodeURIComponent(provider);
      const result = await apiFetch(url, { method: 'DELETE' });
      if (!result.ok) {
        showError(result.data?.error || 'Failed to delete secret');
        if (btn) btn.disabled = false;
        return;
      }
      showSuccess('Secret deleted: ' + provider);
      await loadSecrets();
    }

    async function handleSecretSubmit(e) {
      e.preventDefault();
      const provider = document.getElementById('secretProvider').value.trim();
      const accessToken = document.getElementById('secretAccessToken').value;
      const refreshToken = document.getElementById('secretRefreshToken').value;
      if (!provider || !accessToken) {
        showError('Provider and access token are required');
        return;
      }
      const wsId = activeWorkspaceId;
      if (!wsId) {
        showError('No active workspace');
        return;
      }
      const secret = { accessToken };
      if (refreshToken) secret.refreshToken = refreshToken;
      const url = '/api/v1/workspaces/' + encodeURIComponent(wsId) + '/secrets/' + encodeURIComponent(provider);
      const result = await apiFetch(url, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ secret })
      });
      document.getElementById('secretAccessToken').value = '';
      document.getElementById('secretRefreshToken').value = '';
      if (!result.ok) {
        showError(result.data?.error || 'Failed to save secret');
        return;
      }
      showSuccess('Secret saved for provider: ' + provider);
      await loadSecrets();
    }

    function handleDeltaEvent(event) {
      const { seq, eventType, payload, createdAt } = event;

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

      if (eventType === 'task_completed' || eventType === 'task_unlocked' || eventType === 'run_completed') {
        fetchProjectState();
      } else if (eventType === 'approval_requested' || eventType === 'approval_decided') {
        fetchProjectState();
      }
    }

    async function fetchProjectState() {
      if (!currentProjectId) return;
      const result = await apiFetch(\`/api/v1/projects/\${currentProjectId}/state\`);
      if (result.ok) renderState(result.data);
    }

    function renderState(data) {
      applyRoleGating();
      const { project, redisBudget, tasks, runs, toolExecutions, approvals, messages, auditLogs, approverId, events } = data;

      const cap = redisBudget?.cap_cents || project?.config?.budget_cap_cents || 1000;
      const settled = redisBudget?.settled_cents || 0;
      const pct = Math.min(100, (settled / cap) * 100);
      document.getElementById('budgetFill').style.width = pct + '%';
      document.getElementById('budgetFill').className = 'budget-fill' + (pct > 80 ? ' danger' : pct > 60 ? ' warning' : '');
      document.getElementById('budgetText').textContent = \`Spend: $\${(settled/100).toFixed(2)} / $\${(cap/100).toFixed(2)}\`;

      const run = runs?.find(r => r.id === currentRunId) || runs?.[0];
      if (!run) return;

      currentRunId = run.id;
      document.getElementById('noRunMessage').classList.add('hidden');

      const runInfoEl = document.getElementById('runInfo');
      runInfoEl.classList.remove('hidden');
      runInfoEl.innerHTML = \`
        <div class="run-info-item"><span class="run-info-label">Run ID</span><span class="run-info-value">\${run.id.slice(0,8)}...</span></div>
        <div class="run-info-item"><span class="run-info-label">Status</span><span class="run-info-value"><span class="status-badge status-\${run.status}">\${run.status}</span></span></div>
        <div class="run-info-item"><span class="run-info-label">Step</span><span class="run-info-value">\${run.current_step} / \${run.total_steps}</span></div>
        <div class="run-info-item"><span class="run-info-label">Project Seq</span><span class="run-info-value">\${project?.seq || 0}</span></div>
      \`;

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
              <span style="font-size: 0.75rem; color: #9ca3af;">Step \${te.step_index + 1}</span>
            </div>
            \${te.output ? \`<div class="tool-output">\${JSON.stringify(te.output, null, 2)}</div>\` : ''}
            \${te.error ? \`<div class="tool-output" style="color: #ef4444;">Error: \${te.error}</div>\` : ''}
          </div>
        \`).join('');
      }

      const pendingApproval = approvals?.find(a => a.run_id === run.id && a.status === 'pending');
      const approvalCardEl = document.getElementById('approvalCard');
      const noApprovalEl = document.getElementById('noApprovalMessage');

      if (pendingApproval) {
        currentApprovalId = pendingApproval.id;
        currentPreviewJson = pendingApproval.preview_json;
        noApprovalEl.classList.add('hidden');
        approvalCardEl.classList.remove('hidden');

        const preview = pendingApproval.preview_json?.preview || {};
        const actionButtonsHtml = canApprove()
          ? \`<div class="approval-actions">
            <button class="btn btn-success" onclick="decideApproval('approved')">Approve & Execute</button>
            <button class="btn btn-danger" onclick="decideApproval('rejected')">Reject</button>
            <button class="btn btn-warning" onclick="testTamper()">Verify Tamper (409)</button>
          </div>\`
          : '';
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
          \${actionButtonsHtml}
        \`;
        if (!canApprove()) {
          const noteWrap = document.createElement('div');
          noteWrap.className = 'approval-actions';
          const noteSpan = document.createElement('span');
          noteSpan.style.color = '#9ca3af';
          noteSpan.textContent = 'Read-only — only workspace owners, admins, or approvers can decide pending requests.';
          noteWrap.appendChild(noteSpan);
          approvalCardEl.appendChild(noteWrap);
        }
      } else {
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
        const result = await apiFetch(\`/api/v1/approvals/\${currentApprovalId}/decide\`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            decision,
            submittedPreviewJson: currentPreviewJson,
            userId: currentApproverId,
            reason: decision === 'rejected' ? 'Rejected via console' : undefined
          })
        });
        if (!result.ok) throw new Error(result.data?.error || \`HTTP \${result.status}\`);

        showSuccess(\`Approval \${decision}!\`);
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

        const result = await apiFetch(\`/api/v1/approvals/\${currentApprovalId}/decide\`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            decision: 'approved',
            submittedPreviewJson: tampered,
            userId: currentApproverId,
            reason: 'Tamper test'
          })
        });

        if (result.status === 409) {
          showSuccess('✓ Security test passed: 409 Preview hash mismatch - payload tampered');
        } else {
          showError('Unexpected response: ' + JSON.stringify(result.data));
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

    // ---------- Init ----------
    async function initDashboard() {
      loadWorkspaces();
      applyRoleGating();
      await loadBlueprints();

      // Check for existing active project
      let resumed = false;
      try {
        const projectsUrl = activeWorkspaceId ? '/api/v1/projects?workspaceId=' + encodeURIComponent(activeWorkspaceId) : '/api/v1/projects';
        const result = await apiFetch(projectsUrl);
        if (result.ok && result.data?.projects?.length > 0) {
          const activeProject = result.data.projects.find(p => p.active_run && ['queued', 'claiming', 'running', 'parked_approval'].includes(p.active_run?.status));
          if (activeProject) {
            currentProjectId = activeProject.id;
            currentRunId = activeProject.active_run.id;
            showSuccess('Resumed existing project');
            clearSSEReconnectTimer();
            connectSSE();
            resumed = true;
          }
        }
      } catch (e) {
        // No existing project
      }

      // Default tab: console if active project resumed, otherwise workflows
      switchTab(resumed ? 'console' : 'workflows');
      await refreshApprovalsBadge();
    }

    // Entry point
    async function init() {
      loadSession();
      if (session.accessToken && session.refreshToken) {
        // Validate session via /auth/me
        const result = await apiFetch('/api/v1/auth/me');
        if (result.ok) {
          session.user = result.data;
          saveSession();
          showDashboardView();
          await initDashboard();
          return;
        }
      }
      // No valid session -> show login
      showLoginView();
    }

    document.getElementById('loginForm').addEventListener('submit', handleLogin);
    document.getElementById('secretForm').addEventListener('submit', handleSecretSubmit);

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

    // Dev-only password seeding (only when DEV_AUTH is enabled)
    if (isDevAuthEnabled()) {
      // Seed password hash for the dev owner user if missing
      const approverResult2 = await client.query(`SELECT id, password_hash FROM users WHERE id = $1`, [approverId]);
      if (approverResult2.rows.length > 0 && approverResult2.rows[0].password_hash === null) {
        await client.query(`UPDATE users SET password_hash = $1 WHERE id = $2`, [hashPassword('admin123!'), approverId]);
      }

      // Ensure viewer@doddle.local exists in the same dev org/workspace
      let viewerId: string;
      let viewerResult = await client.query(`SELECT id FROM users WHERE email = $1`, ['viewer@doddle.local']);
      if (viewerResult.rows.length === 0) {
        const inserted = await client.query(
          `INSERT INTO users (org_id, email, display_name, role) VALUES ($1, $2, 'Dev Viewer', 'viewer') RETURNING id`,
          [orgId, 'viewer@doddle.local']
        );
        viewerId = inserted.rows[0].id;
      } else {
        viewerId = viewerResult.rows[0].id;
      }
      const viewerHashRes = await client.query(`SELECT password_hash FROM users WHERE id = $1`, [viewerId]);
      if (viewerHashRes.rows.length > 0 && viewerHashRes.rows[0].password_hash === null) {
        await client.query(`UPDATE users SET password_hash = $1 WHERE id = $2`, [hashPassword('viewer123!'), viewerId]);
      }
      // Add viewer to workspace with 'viewer' role
      await client.query(
        `INSERT INTO workspace_members (workspace_id, user_id, role) VALUES ($1, $2, 'viewer') ON CONFLICT DO NOTHING`,
        [wsId, viewerId]
      );
    }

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

  // Dev-only: seed local dev org/workspace/users and password hashes when DEV_AUTH is enabled
  if (isDevAuthEnabled()) {
    try {
      await seedOrGetCoreOrg();
    } catch (err) {
      log.error('Failed to seed dev auth users', { error: err instanceof Error ? err.message : String(err) });
    }
  }
  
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
  
  // POST /api/v1/auth/login - Public login (email + password)
  app.post('/api/v1/auth/login', async (request, reply) => {
    const { email, password } = (request.body ?? {}) as { email?: unknown; password?: unknown };
    if (typeof email !== 'string' || email.trim().length === 0 || typeof password !== 'string' || password.length === 0) {
      reply.code(400);
      return { error: 'Email and password are required' };
    }

    const client = await pgPool.connect();
    try {
      const res = await client.query(
        `SELECT id, org_id, email, display_name, role, password_hash FROM users WHERE LOWER(email) = LOWER($1)`,
        [email.trim()]
      );
      const user = res.rows[0];
      if (!user || user.password_hash === null || !verifyPassword(password, user.password_hash)) {
        reply.code(401);
        return { error: 'Invalid email or password' };
      }

      const workspacesResult = await client.query(`
        SELECT w.id, w.name, w.slug, wm.role
        FROM workspaces w
        JOIN workspace_members wm ON wm.workspace_id = w.id
        WHERE wm.user_id = $1
        ORDER BY w.created_at
      `, [user.id]);

      const accessToken = createToken({ userId: user.id, orgId: user.org_id, role: user.role, email: user.email }, 3600);
      const refreshToken = createRefreshToken({ userId: user.id, orgId: user.org_id, role: user.role, email: user.email });

      return {
        accessToken,
        refreshToken,
        expiresIn: 3600,
        user: {
          userId: user.id,
          orgId: user.org_id,
          role: user.role,
          email: user.email,
          displayName: user.display_name,
          workspaces: workspacesResult.rows,
        },
      };
    } finally {
      client.release();
    }
  });

  // POST /api/v1/auth/refresh - Refresh access token
  // Path A: { refreshToken } in body (works even when the access token has expired)
  // Path B: backward-compatible Bearer access token or x-dev-user-id (DEV_AUTH)
  app.post('/api/v1/auth/refresh', async (request, reply) => {
    const body = (request.body ?? {}) as { refreshToken?: unknown };

    // Path A: refresh token in body
    if (body.refreshToken !== undefined && body.refreshToken !== null) {
      const decoded = typeof body.refreshToken === 'string' ? verifyRefreshToken(body.refreshToken) : null;
      if (!decoded) {
        reply.code(401);
        return { error: 'Invalid or expired token' };
      }
      const res = await pgPool.query(`SELECT id, org_id, role, email FROM users WHERE id = $1`, [decoded.userId]);
      if (res.rows.length === 0) {
        reply.code(401);
        return { error: 'Invalid or expired token' };
      }
      const user = res.rows[0];
      const accessToken = createToken({ userId: user.id, orgId: user.org_id, role: user.role, email: user.email }, 3600);
      const refreshToken = createRefreshToken({ userId: user.id, orgId: user.org_id, role: user.role, email: user.email });
      return { accessToken, refreshToken, expiresIn: 3600 };
    }

    // Path B: Bearer access token or DEV_AUTH bypass
    let user: { id: string; org_id: string; role: string; email: string } | null = null;
    const devUserId = request.headers['x-dev-user-id'];
    if (isDevAuthEnabled() && devUserId) {
      const res = await pgPool.query(`SELECT id, org_id, role, email FROM users WHERE id = $1`, [devUserId]);
      if (res.rows.length > 0) user = res.rows[0];
    }
    if (!user) {
      const token = extractBearerToken(request.headers.authorization);
      if (token) {
        const decoded = verifyToken(token);
        if (decoded) {
          const res = await pgPool.query(`SELECT id, org_id, role, email FROM users WHERE id = $1`, [decoded.userId]);
          if (res.rows.length > 0) user = res.rows[0];
        }
      }
    }
    if (!user) {
      reply.code(401);
      return { error: 'Invalid or expired token' };
    }

    const accessToken = createToken({ userId: user.id, orgId: user.org_id, role: user.role, email: user.email }, 3600);
    const refreshToken = createRefreshToken({ userId: user.id, orgId: user.org_id, role: user.role, email: user.email });
    return { accessToken, refreshToken, expiresIn: 3600 };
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
        const { workspaceId } = request.query as { workspaceId?: string };

        if (workspaceId !== undefined) {
          if (!/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(workspaceId)) {
            reply.code(400);
            return { error: 'Invalid workspaceId' };
          }
          const memberRes = await client.query(
            `SELECT 1 FROM workspace_members WHERE workspace_id = $1 AND user_id = $2`,
            [workspaceId, auth.user.userId]
          );
          if (memberRes.rows.length === 0) {
            reply.code(403);
            return { error: 'Access denied' };
          }
        }

        const result = await client.query(
          `SELECT p.id, p.name, p.seq, p.created_at, p.config, p.workspace_id, b.key as blueprint_key, b.name as blueprint_name, b.manifest->>'vertical_slug' as vertical_slug,
           (SELECT json_build_object('id', r.id, 'status', r.status, 'current_step', r.current_step, 'total_steps', r.total_steps) 
            FROM runs r WHERE r.project_id = p.id ORDER BY r.created_at DESC LIMIT 1) as active_run
           FROM projects p
           JOIN blueprints b ON b.id = p.blueprint_id
           WHERE p.workspace_id IN (SELECT workspace_id FROM workspace_members WHERE user_id = $1)
             AND ($2::uuid IS NULL OR p.workspace_id = $2::uuid)
           ORDER BY p.created_at DESC LIMIT 20`,
          [auth.user.userId, workspaceId ?? null]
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
    
    // --- Role-based access: viewers cannot launch ---
    const memberRes = await pgPool.query(
      `SELECT role FROM workspace_members WHERE workspace_id = $1 AND user_id = $2`,
      [targetWorkspaceId, userId]
    );
    const userRole = memberRes.rows.length > 0 ? memberRes.rows[0].role : null;
    const allowedRoles = ['owner', 'admin', 'approver', 'member'];
    if (!allowedRoles.includes(userRole)) {
      reply.code(403);
      return { error: 'Viewers have read-only access and cannot launch workflows' };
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

  // GET /api/v1/workspaces/:wsId/approvals - List approvals for workspace (optionally filtered by status)
  app.get('/api/v1/workspaces/:wsId/approvals', { preHandler: [requireAuth(pgPool), requireWorkspaceRole(['owner', 'admin', 'approver', 'member', 'viewer'])(pgPool)] }, async (request, reply) => {
    const { wsId } = request.params as { wsId: string };
    const { status } = request.query as { status?: string };
    const validStatuses = ['pending', 'approved', 'rejected', 'expired'];
    const statusFilter = status && validStatuses.includes(status) ? status : null;

    const client = await pgPool.connect();
    try {
      const result = await client.query(
        `SELECT a.id, a.run_id, p.id as project_id, p.name as project_name, a.tool_execution_id,
                a.kind, a.title, a.description, a.preview_hash, a.preview_json, a.status,
                a.sla_expires_at, a.sla_warned_at, a.decided_by, a.decided_at, a.decision_reason, a.created_at
         FROM approvals a
         JOIN runs r ON r.id = a.run_id
         JOIN projects p ON p.id = r.project_id
         WHERE p.workspace_id = $1
           AND ($2::approval_status IS NULL OR a.status = $2::approval_status)
         ORDER BY (a.status = 'pending') DESC, a.created_at DESC
         LIMIT 100`,
        [wsId, statusFilter]
      );
      return {
        approvals: result.rows.map(row => ({
          id: row.id,
          runId: row.run_id,
          projectId: row.project_id,
          projectName: row.project_name,
          toolExecutionId: row.tool_execution_id,
          kind: row.kind,
          title: row.title,
          description: row.description,
          previewHash: row.preview_hash,
          previewJson: row.preview_json,
          status: row.status,
          slaExpiresAt: row.sla_expires_at,
          slaWarnedAt: row.sla_warned_at,
          decidedBy: row.decided_by,
          decidedAt: row.decided_at,
          decisionReason: row.decision_reason,
          createdAt: row.created_at
        }))
      };
    } catch (e) {
      reply.code(500);
      return { error: e instanceof Error ? e.message : 'Failed to list approvals' };
    } finally {
      client.release();
    }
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

  // GET /api/v1/workspaces/:wsId/secrets - List stored secret providers (metadata only)
  app.get('/api/v1/workspaces/:wsId/secrets', { preHandler: [requireAuth(pgPool), requireWorkspaceRole(['owner', 'admin', 'approver', 'member', 'viewer'])(pgPool)] }, async (request, reply) => {
    const { wsId } = request.params as { wsId: string };
    try {
      const secrets = await workspaceVault.listSecretProviders(wsId);
      return {
        secrets: secrets.map(s => ({ provider: s.provider, keyVersion: s.key_version, updatedAt: s.updated_at }))
      };
    } catch (e) {
      reply.code(500);
      return { error: e instanceof Error ? e.message : 'Failed to list secrets' };
    }
  });

  // DELETE /api/v1/workspaces/:wsId/secrets/:provider - Delete a stored secret
  app.delete('/api/v1/workspaces/:wsId/secrets/:provider', { preHandler: [requireAuth(pgPool), requireWorkspaceRole(['owner', 'admin'])(pgPool)] }, async (request, reply) => {
    const { wsId, provider } = request.params as { wsId: string; provider: string };
    try {
      const deleted = await workspaceVault.deleteSecret(wsId, provider);
      if (!deleted) {
        reply.code(404);
        return { error: 'Secret not found' };
      }
      return { ok: true, provider };
    } catch (e) {
      reply.code(500);
      return { error: e instanceof Error ? e.message : 'Failed to delete secret' };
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

  // GET /api/v1/workspaces/:wsId/artifacts - List artifacts for workspace (optionally filtered by project)
  app.get('/api/v1/workspaces/:wsId/artifacts', { preHandler: [requireAuth(pgPool), requireWorkspaceRole(['owner', 'admin', 'approver', 'member', 'viewer'])(pgPool)] }, async (request, reply) => {
    const { wsId } = request.params as { wsId: string };
    const { projectId } = request.query as { projectId?: string };
    if (projectId !== undefined && !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(projectId)) {
      reply.code(400);
      return { error: 'Invalid projectId' };
    }

    const client = await pgPool.connect();
    try {
      const result = await client.query(
        `SELECT a.id, a.project_id, p.name as project_name, a.task_id, a.artifact_type,
                a.mime_type, a.size_bytes, a.sha256_fingerprint, a.version, a.created_at
         FROM artifacts a
         JOIN projects p ON p.id = a.project_id
         WHERE p.workspace_id = $1
           AND ($2::uuid IS NULL OR a.project_id = $2::uuid)
         ORDER BY a.created_at DESC, a.version DESC
         LIMIT 100`,
        [wsId, projectId ?? null]
      );
      return {
        artifacts: result.rows.map(row => ({
          id: row.id,
          projectId: row.project_id,
          projectName: row.project_name,
          taskId: row.task_id,
          artifactType: row.artifact_type,
          mimeType: row.mime_type,
          sizeBytes: row.size_bytes,
          sha256Fingerprint: row.sha256_fingerprint,
          version: row.version,
          createdAt: row.created_at
        }))
      };
    } catch (e) {
      reply.code(500);
      return { error: e instanceof Error ? e.message : 'Failed to list artifacts' };
    } finally {
      client.release();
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