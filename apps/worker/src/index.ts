import { Pool } from 'pg';
import { Redis } from 'ioredis';
import { S3Client } from '@aws-sdk/client-s3';
import { BudgetGuard, StepMachine, Approvals, createBudgetGuard, createStepMachine, createApprovals, ToolDefinition, LLMGateway, createLLMGateway, BlueprintManifest, sweepExpiredApprovals,  createSLASweeper, StepExecutionResult } from '@doddle/kernel';
import type { RunDto, ToolExecutionDto, ApprovalDto, MutationTier, ToolExecStatus, TaskDto } from '@doddle/contracts';
import { BLUEPRINTS, BlueprintKey, BlueprintManifestDto } from '@doddle/contracts';
import { WorkspaceVault, createWorkspaceVault, ArtifactStore, createArtifactStore, registerNativeLaneAConnectors, loadMcpToolsIntoRegistry, closeAllMcpClients } from '@doddle/connectors';
import { createLogger, redactUrl } from '@doddle/kernel';
import type { VaultSecret } from '@doddle/connectors';
import 'dotenv/config';

const DATABASE_URL = process.env.DATABASE_URL || 'postgresql://doddle:doddle_dev_password@localhost:15432/doddle_os';
const REDIS_URL = process.env.REDIS_URL || 'redis://localhost:16379';
const WORKER_ID = process.env.WORKER_ID || `worker-${process.pid}-${Date.now()}`;
const REQUESTER_ID = process.env.REQUESTER_ID || 'ac9a588f-595f-4e00-9769-2365de32d473';
const POLL_INTERVAL_MS = parseInt(process.env.POLL_INTERVAL_MS || '100', 10);
const IDLE_BACKOFF_MS = parseInt(process.env.IDLE_BACKOFF_MS || '1000', 10);
const LEASE_SECONDS = parseInt(process.env.LEASE_SECONDS || '30', 10);
const MAX_PER_PROJECT = parseInt(process.env.MAX_PER_PROJECT || '5', 10);
const GEMINI_API_KEY = process.env.GEMINI_API_KEY || '';
const LLM_MODEL = process.env.LLM_MODEL || 'gemini-3.5-flash-lite';

const log = createLogger('worker', { workerId: WORKER_ID });

let slaSweeper: ReturnType<typeof createSLASweeper> | null = null;
let isShuttingDown = false;
let activeRunId: string | null = null;
let inFlightStep: Promise<StepExecutionResult> | null = null;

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

// Tool Definitions - all tools from both blueprints
const tools = new Map<string, ToolDefinition>();

// Register native Lane A connectors
registerNativeLaneAConnectors({
  registry: tools,
  config: {
    artifacts: artifactStore,
    vault: workspaceVault,
    getWorkspaceId: async (projectId: string) => {
      const client = await pgPool.connect();
      try {
        const result = await client.query(
          `SELECT w.id FROM workspaces w
           JOIN projects p ON p.workspace_id = w.id
           WHERE p.id = $1`,
          [projectId]
        );
        return result.rows[0]?.id || 'core-ws';
      } finally {
        client.release();
      }
    },
  },
});

// M0: Domain Audit (AI Visibility Audit)
tools.set('m0_domain_audit', {
  name: 'm0_domain_audit',
  tier: 'M0',
  paramsSchema: (BLUEPRINTS.ai_visibility_audit.tasks.find(t => t.tool === 'm0_domain_audit')?.params_schema as ToolDefinition['paramsSchema']) || {},
  execute: async (input: Record<string, unknown>) => {
    const domain = input.domain as string || 'example.com';
    console.log(`[M0] Fetching domain audit for ${domain}...`);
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
    console.log(`[M0] Enriching lead: ${prospect_name} at ${company_domain}...`);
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
    console.log(`[M1] Drafting outreach for ${(enrichment_data?.prospect_name as string) || 'prospect'}...`);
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
    console.log(`[M3] Sending client report to ${to}...`);
    await new Promise(resolve => setTimeout(resolve, 200));
    const messageId = `msg_${Date.now()}_${Math.random().toString(36).substr(2, 9)}`;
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
    console.log(`[M3] Sending outreach email to ${prospect_name} (${to})...`);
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

// Blueprint cache - loaded per run from database
const blueprintCache = new Map<string, BlueprintManifestDto>();

async function getBlueprintForProject(projectId: string): Promise<BlueprintManifestDto> {
  if (blueprintCache.has(projectId)) {
    return blueprintCache.get(projectId)!;
  }
  
  const client = await pgPool.connect();
  try {
    const result = await client.query(
      `SELECT b.manifest FROM blueprints b
       JOIN projects p ON p.blueprint_id = b.id
       WHERE p.id = $1`,
      [projectId]
    );
    
    if (result.rows.length === 0) {
      throw new Error(`Blueprint manifest not found for project ${projectId}`);
    }
    
    const manifest = result.rows[0].manifest as BlueprintManifestDto;
    blueprintCache.set(projectId, manifest);
    return manifest;
  } finally {
    client.release();
  }
}

async function getWorkspaceIdForProject(projectId: string): Promise<string | null> {
  const client = await pgPool.connect();
  try {
    const result = await client.query(
      `SELECT workspace_id FROM projects WHERE id = $1`,
      [projectId]
    );
    return result.rows[0]?.workspace_id || null;
  } finally {
    client.release();
  }
}

async function getStepMachineForRun(run: RunDto): Promise<StepMachine> {
  const blueprint = await getBlueprintForProject(run.project_id);

  // Start with a shallow copy of the base native registry so per-workspace
  // MCP tools never leak between workspaces.
  const runTools = new Map(tools);

  // Resolve the workspace for this run and load its configured MCP servers.
  const workspaceId = await getWorkspaceIdForProject(run.project_id);
  if (workspaceId) {
    const client = await pgPool.connect();
    try {
      const result = await client.query(
        `SELECT namespace, url, tier_overrides FROM workspace_mcp_servers WHERE workspace_id = $1 AND enabled = true`,
        [workspaceId]
      );
      for (const row of result.rows) {
        try {
          await loadMcpToolsIntoRegistry({
            registry: runTools,
            vault: workspaceVault,
            workspaceId,
            server: { url: row.url, namespace: row.namespace, tierOverrides: row.tier_overrides ?? {} },
          });
        } catch (err) {
          log.error('Failed to load MCP server', { namespace: row.namespace, error: err instanceof Error ? err.message : String(err) });
        }
      }
    } finally {
      client.release();
    }
  }

  return createStepMachine({
    pgPool,
    budgetGuard,
    tools: runTools,
    workerId: WORKER_ID,
    requesterId: REQUESTER_ID,
    llmGateway,
    blueprintManifest: blueprint,
    redis
  });
}

async function claimNextRun(): Promise<RunDto | null> {
  const client = await pgPool.connect();
  try {
    const result = await client.query(
      `SELECT 
        run_id as id,
        project_id,
        pipeline_id,
        task_id,
        thread_id,
        current_step,
        total_steps,
        step_results,
        status,
        worker_id,
        lease_expires_at
      FROM claim_next_run($1, $2, $3)`,
      [WORKER_ID, LEASE_SECONDS, MAX_PER_PROJECT]
    );
    
    if (result.rows.length === 0) {
      return null;
    }
    
    return result.rows[0] as RunDto & { status: string; worker_id: string | null; lease_expires_at: string | null };
  } finally {
    client.release();
  }
}

async function main(): Promise<void> {
  log.info('Starting worker...');
  log.info('Database connection info', { url: redactUrl(DATABASE_URL) });
  log.info('Redis connection info', { url: redactUrl(REDIS_URL) });
  log.info('LLM Gateway status', { configured: llmGateway.isConfigured(), model: LLM_MODEL });
  log.info('Registered tools', { tools: Array.from(tools.keys()) });
  
  await budgetGuard.connect();
  
  // Start SLA sweeper
  slaSweeper = createSLASweeper(pgPool, redis, { intervalMs: 30000 });
  slaSweeper.start();
  log.info('SLA Sweeper started', { intervalMs: 30000 });
  
  log.info('Connected to infrastructure');
  
  let idleCount = 0;
  
  while (!isShuttingDown) {
    try {
      const run = await claimNextRun();
      
      if (!run) {
        idleCount++;
        if (idleCount === 1) {
          log.info('No runs available, waiting', { idleCount, workerId: WORKER_ID });
        }
        // Interruptible backoff so shutdown doesn't stall
        let slept = 0;
        const chunkMs = 200;
        while (!isShuttingDown && slept < IDLE_BACKOFF_MS) {
          await new Promise(resolve => setTimeout(resolve, Math.min(chunkMs, IDLE_BACKOFF_MS - slept)));
          slept += chunkMs;
        }
        continue;
      }
      
      idleCount = 0;
      
      // Detect lease reclamation: run has current_step > 0 meaning it had progress before we claimed it
      const wasReclaimed = run.current_step > 0;
      const projId = run.project_id ?? 'unknown';
      if (wasReclaimed) {
        log.info('Lease reclaimed', { runId: run.id, projectId: projId, step: run.current_step, totalSteps: run.total_steps });
      } else {
        log.info('Claimed run', { runId: run.id, projectId: projId, step: run.current_step + 1, totalSteps: run.total_steps });
      }
      
      // Get step machine for this run's blueprint
      const stepMachine = await getStepMachineForRun(run);
      
      // Execute the step, tracked for graceful shutdown
      activeRunId = run.id;
      const stepPromise = stepMachine.executeStep(run);
      inFlightStep = stepPromise;
      const result = await stepPromise;
      activeRunId = null;
      inFlightStep = null;
      
      if (result.error) {
        log.error('Step execution error', { runId: run.id, projectId: projId, error: result.error });
      }
      
      log.info('Step result', { runId: run.id, projectId: projId, runStatus: result.run.status, shouldContinue: result.shouldContinue });
      
      if (result.toolExecution) {
        log.info('Tool execution', { runId: run.id, projectId: projId, tool: result.toolExecution.tool_name, status: result.toolExecution.status });
      }
      
      if (result.approval) {
        log.info('Approval required', { runId: run.id, projectId: projId, approvalId: result.approval.id, approvalStatus: result.approval.status });
      }
      
      if (!result.shouldContinue) {
        if (result.run.status === 'completed') {
          log.info('Run completed', { runId: run.id, projectId: projId });
        } else if (result.run.status === 'parked_approval') {
          log.info('Run parked awaiting approval', { runId: run.id, projectId: projId });
        }
      }
      
      // Small delay between steps
      await new Promise(resolve => setTimeout(resolve, 50));
      
    } catch (error) {
      log.error('Worker error', { error: error instanceof Error ? error.message : String(error) });
      await new Promise(resolve => setTimeout(resolve, 1000));
    }
  }
}

// nothing

async function shutdown(signal: string): Promise<void> {
  if (isShuttingDown) return;
  isShuttingDown = true;
  log.info('Worker shutting down', { signal, activeRunId });
  const forceExit = setTimeout(() => process.exit(1), 10000);
  forceExit.unref();

  // Wait for any in-flight step (with a 7s cap)
  if (inFlightStep) {
    await Promise.race([
      inFlightStep,
      new Promise(resolve => setTimeout(resolve, 7000)),
    ]);
  }
  // If the step is still in flight, release its lease early so another
  // worker can reclaim it immediately. Column names verified from
  // packages/db/schema.sql: runs has status, worker_id, lease_expires_at.
  if (activeRunId) {
    try {
      const client = await pgPool.connect();
      try {
        await client.query(
          `UPDATE runs SET status = 'queued', worker_id = NULL, lease_expires_at = NULL, updated_at = now() WHERE id = $1 AND status IN ('claiming', 'running')`,
          [activeRunId]
        );
      } finally {
        client.release();
      }
    } catch {
      // ignore lease release errors on shutdown
    }
  }

  slaSweeper?.stop();
  await closeAllMcpClients();
  await budgetGuard.disconnect();
  try {
    await redis.quit();
  } catch {
    await redis.disconnect();
  }
  await pgPool.end();
  log.info('Worker shutdown complete');
  process.exit(0);
}

process.on('SIGINT', () => { void shutdown('SIGINT'); });
process.on('SIGTERM', () => { void shutdown('SIGTERM'); });

main().catch(err => {
  log.error('Fatal error', { error: err instanceof Error ? err.message : String(err) });
  process.exit(1);
});