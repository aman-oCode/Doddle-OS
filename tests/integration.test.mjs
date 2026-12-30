// Task 2A — Integration tests (live Docker stack).
// Uses node:test + node:assert/strict. Spawns @doddle/server on port 3991 with DEV_AUTH=0.
import { describe, before, after, test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { createHash, randomUUID } from 'node:crypto';
import { createRequire } from 'node:module';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { createToken, verifyToken, hashPassword } from '../apps/server/dist/auth.js';

const ROOT_DIR = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');

// Third-party deps used by tests are resolved from the workspace packages that
// declare them (root package.json has no dependencies, so bare imports like
// 'pg' would fail under strict `pnpm install --frozen-lockfile` in CI).
const requireFromConnectors = createRequire(new URL('../packages/connectors/package.json', import.meta.url));
const requireFromServer = createRequire(new URL('../apps/server/package.json', import.meta.url));
const { Pool } = requireFromConnectors('pg');
const { Redis } = requireFromServer('ioredis');

// ---------- env ----------
function parseEnv(text) {
  const env = {};
  for (const line of text.split('\n')) {
    const m = line.match(/^([A-Za-z_][A-Za-z0-9_]*)=(.*)$/);
    if (m) env[m[1]] = m[2];
  }
  return env;
}
const rootEnv = parseEnv(readFileSync(path.join(ROOT_DIR, '.env'), 'utf-8'));
const DATABASE_URL = rootEnv.DATABASE_URL || 'postgresql://doddle:doddle_dev_password@localhost:15432/doddle_os';
const REDIS_URL = rootEnv.REDIS_URL || 'redis://localhost:16379';
const VAULT_MASTER_KEY_HEX = rootEnv.VAULT_MASTER_KEY_HEX || '6c300648c8bd39400ebfa9c7a46cc6ba11b3886d5e0de3e3f0a66573e86f2425';
const JWT_SECRET = rootEnv.JWT_SECRET || 'dev-secret-change-in-production-min-32-chars';

// ---------- ids ----------
const PREFIX = `t${Date.now().toString(36)}${Math.random().toString(36).slice(2, 8)}`;
const ORG_SLUG = `${PREFIX}-org`;
const WS1_SLUG = `${PREFIX}-ws1`;
const WS2_SLUG = `${PREFIX}-ws2`;
const ownerId = '11111111-1111-4111-8111-111111111111';
const viewerId = '22222222-2222-4222-8222-222222222222';
const apprId = '33333333-3333-4333-8333-333333333333';
const taskId = '44444444-4444-4444-8444-444444444444';
let ARTIFACT_ID;
let orgId;

// ---------- fetch helper ----------
async function api(method, url, { token, headers, body } = {}) {
  const h = { ...(headers || {}) };
  if (token) h['authorization'] = `Bearer ${token}`;
  if (body !== undefined) h['content-type'] = 'application/json';
  const res = await fetch(url, {
    method,
    headers: h,
    body: body !== undefined ? JSON.stringify(body) : undefined,
  });
  const text = await res.text();
  let json = null;
  try { json = JSON.parse(text); } catch { /* ignore */ }
  return { status: res.status, body: json !== null ? json : text };
}

// ---------- canonical hash (mirrors Approvals.computePreviewHash) ----------
function canonicalJson(obj) {
  if (obj === null) return 'null';
  if (typeof obj !== 'object') return JSON.stringify(obj);
  if (Array.isArray(obj)) return '[' + obj.map(canonicalJson).join(',') + ']';
  const keys = Object.keys(obj).sort();
  return '{' + keys.map(k => JSON.stringify(k) + ':' + canonicalJson(obj[k])).join(',') + '}';
}
function previewHashFor(obj) {
  return createHash('sha256').update(canonicalJson(obj)).digest('hex');
}

// ---------- test scaffolding ----------
let pgPool = null;
let redis = null;
let serverProc = null;
let cleanupFn = null;

async function startServer() {
  const env = {
    ...process.env,
    PORT: '3991',
    DEV_AUTH: '0',
    DATABASE_URL,
    REDIS_URL,
    S3_ENDPOINT: rootEnv.S3_ENDPOINT || 'http://localhost:4566',
    S3_REGION: rootEnv.S3_REGION || 'us-east-1',
    S3_ACCESS_KEY: rootEnv.S3_ACCESS_KEY || 'test',
    S3_SECRET_KEY: rootEnv.S3_SECRET_KEY || 'test',
    S3_BUCKET: rootEnv.S3_BUCKET || 'doddle-artifacts',
    VAULT_MASTER_KEY_HEX,
    JWT_SECRET,
    NODE_ENV: 'development',
  };
  serverProc = spawn('node', ['apps/server/dist/index.js'], { env, cwd: ROOT_DIR, stdio: 'pipe' });
  // wait for health
  for (let i = 0; i < 60; i++) {
    await new Promise(r => setTimeout(r, 500));
    try {
      const res = await fetch('http://localhost:3991/api/v1/health');
      if (res.ok) return;
    } catch { /* retry */ }
  }
  throw new Error('server did not start');
}
async function stopServer() {
  if (serverProc) {
    try { serverProc.kill('SIGTERM'); } catch {}
    await new Promise(r => setTimeout(r, 1000));
    try { serverProc.kill('SIGKILL'); } catch {}
    serverProc = null;
  }
}

async function seedDatabase() {
  const client = await pgPool.connect();
  try {
    // Pre-clean any leftover users/tasks from failed prior runs (fixed UUIDs would collide)
    await client.query(`DELETE FROM tasks WHERE id = $1`, [taskId]);
    await client.query(`DELETE FROM users WHERE id IN ($1,$2,$3)`, [ownerId, viewerId, apprId]);
    await client.query(`DELETE FROM orgs WHERE slug=$1`, [ORG_SLUG]);
    // org
    await client.query(`INSERT INTO orgs (name, slug) VALUES ($1,$2) RETURNING id`, [`TestOrg ${PREFIX}`, ORG_SLUG]);
    const { rows: orgRows } = await client.query(`SELECT id FROM orgs WHERE slug=$1`, [ORG_SLUG]);
    const orgId = orgRows[0].id;

    // workspace 1
    await client.query(`INSERT INTO workspaces (org_id, name, slug) VALUES ($1,$2,$3) RETURNING id`, [orgId, 'WS1', WS1_SLUG]);
    const { rows: wsRows } = await client.query(`SELECT id FROM workspaces WHERE slug=$1`, [WS1_SLUG]);
    const wsId = wsRows[0].id;

    // workspace 2 (for cross-tenant launch 404)
    await client.query(`INSERT INTO workspaces (org_id, name, slug) VALUES ($1,$2,$3) RETURNING id`, [orgId, 'WS2', WS2_SLUG]);
    const { rows: ws2Rows } = await client.query(`SELECT id FROM workspaces WHERE slug=$1`, [WS2_SLUG]);
    const ws2Id = ws2Rows[0].id;

    // users
    await client.query(`INSERT INTO users (id, org_id, email, display_name, role) VALUES ($1,$2,$3,$4,'owner')`, [ownerId, orgId, `${ownerId}@x.com`, 'Owner']);
    await client.query(`INSERT INTO users (id, org_id, email, display_name, role) VALUES ($1,$2,$3,$4,'viewer')`, [viewerId, orgId, `${viewerId}@x.com`, 'Viewer']);
    await client.query(`INSERT INTO users (id, org_id, email, display_name, role) VALUES ($1,$2,$3,$4,'approver')`, [apprId, orgId, `${apprId}@x.com`, 'Approver']);
    // membership
    await client.query(`INSERT INTO workspace_members (workspace_id, user_id, role) VALUES ($1,$2,'owner'),($1,$3,'viewer'),($1,$4,'approver')`, [wsId, ownerId, viewerId, apprId]);
    // ws2 membership: owner only
    await client.query(`INSERT INTO workspace_members (workspace_id, user_id, role) VALUES ($1,$2,'owner')`, [ws2Id, ownerId]);

    // minimal blueprint row for ws1 (for project creation)
    const manifest = {
      vertical_slug: 'seed', name: 'Seed', version: '1.0.0', description: 'seed',
      roles: [{ key: 'r', name: 'R', description: 'd', tools: [] }],
      tasks: [{ key: 't', name: 'T', description: 'd', role: 'r', tier: 'M0', tool: 'web.fetch', params_schema: {}, depends_on: [], dep_gate: 'all_succeeded' }],
      task_dependencies: [], default_config: {},
    };
    const bpInsert = await client.query(
      `INSERT INTO blueprints (workspace_id, key, version, name, description, manifest) VALUES ($1,$2,$3,$4,$5,$6) RETURNING id`,
      [wsId, 'seed_bp', '1.0.0', 'Seed', 'seed', JSON.stringify(manifest)]
    );
    const bpId = bpInsert.rows[0].id;

    // project in ws1
    const projInsert = await client.query(
      `INSERT INTO projects (workspace_id, blueprint_id, name, config) VALUES ($1,$2,$3,'{"budget_cap_usd":"10","budget_cap_cents":1000}'::jsonb) RETURNING id`,
      [wsId, bpId, 'TestProject']
    );
    const projId = projInsert.rows[0].id;

    // pipeline
    await client.query(`INSERT INTO pipelines (project_id, key, name) VALUES ($1,'main','Main')`, [projId]);
    // task
    await client.query(
      `INSERT INTO tasks (id, pipeline_id, key, name, description, tier, tool_spec, status) VALUES ($1, (SELECT id FROM pipelines WHERE project_id=$2),'t','T','d','M0','{"tool":"web.fetch","params":{},"idempotency_key":"seed"}','pending')`,
      [taskId, projId]
    );
    // thread
    await client.query(`INSERT INTO threads (project_id, task_id, title) VALUES ($1,$2,'T')`, [projId, taskId]);
    // run
    const runInsert = await client.query(
      `INSERT INTO runs (project_id, pipeline_id, task_id, thread_id, current_step, total_steps, status) VALUES ($1, (SELECT id FROM pipelines WHERE project_id=$2), $3, (SELECT id FROM threads WHERE project_id=$1), 0, 1, 'queued') RETURNING id`,
      [projId, projId, taskId]
    );
    const runId = runInsert.rows[0].id;
    // tool execution
    await client.query(
      `INSERT INTO tool_executions (run_id, step_index, tool_name, idempotency_key, tier, input, status) VALUES ($1, 0, 'web.fetch', 'seed_te', 'M0', '{}', 'pending')`,
      [runId]
    );
    return { orgId, wsId, ws2Id, ownerId, viewerId, apprId, projId, runId };
  } finally {
    client.release();
  }
}

async function cleanupDatabase() {
  const client = await pgPool.connect();
  try {
    await client.query(`DELETE FROM approvals WHERE run_id IN (SELECT r.id FROM runs r JOIN projects p ON p.id=r.project_id JOIN workspaces w ON w.id=p.workspace_id WHERE w.slug IN ($1,$2))`, [WS1_SLUG, WS2_SLUG]);
    await client.query(`DELETE FROM tool_executions WHERE run_id IN (SELECT r.id FROM runs r JOIN projects p ON p.id=r.project_id JOIN workspaces w ON w.id=p.workspace_id WHERE w.slug IN ($1,$2))`, [WS1_SLUG, WS2_SLUG]);
    await client.query(`DELETE FROM runs WHERE project_id IN (SELECT p.id FROM projects p JOIN workspaces w ON w.id=p.workspace_id WHERE w.slug IN ($1,$2))`, [WS1_SLUG, WS2_SLUG]);
    await client.query(`DELETE FROM task_dependencies WHERE task_id IN (SELECT t.id FROM tasks t JOIN pipelines pl ON pl.id=t.pipeline_id JOIN projects p ON p.id=pl.project_id JOIN workspaces w ON w.id=p.workspace_id WHERE w.slug IN ($1,$2))`, [WS1_SLUG, WS2_SLUG]);
    await client.query(`DELETE FROM tasks WHERE pipeline_id IN (SELECT pl.id FROM pipelines pl JOIN projects p ON p.id=pl.project_id JOIN workspaces w ON w.id=p.workspace_id WHERE w.slug IN ($1,$2))`, [WS1_SLUG, WS2_SLUG]);
    await client.query(`DELETE FROM threads WHERE project_id IN (SELECT p.id FROM projects p JOIN workspaces w ON w.id=p.workspace_id WHERE w.slug IN ($1,$2))`, [WS1_SLUG, WS2_SLUG]);
    await client.query(`DELETE FROM project_events WHERE project_id IN (SELECT p.id FROM projects p JOIN workspaces w ON w.id=p.workspace_id WHERE w.slug IN ($1,$2))`, [WS1_SLUG, WS2_SLUG]);
    await client.query(`DELETE FROM pipelines WHERE project_id IN (SELECT p.id FROM projects p JOIN workspaces w ON w.id=p.workspace_id WHERE w.slug IN ($1,$2))`, [WS1_SLUG, WS2_SLUG]);
    await client.query(`DELETE FROM projects WHERE workspace_id IN (SELECT id FROM workspaces WHERE slug IN ($1,$2))`, [WS1_SLUG, WS2_SLUG]);
    await client.query(`DELETE FROM blueprints WHERE workspace_id IN (SELECT id FROM workspaces WHERE slug IN ($1,$2))`, [WS1_SLUG, WS2_SLUG]);
    await client.query(`DELETE FROM workspace_members WHERE workspace_id IN (SELECT id FROM workspaces WHERE slug IN ($1,$2))`, [WS1_SLUG, WS2_SLUG]);
    await client.query(`DELETE FROM workspace_secrets WHERE workspace_id IN (SELECT id FROM workspaces WHERE slug IN ($1,$2))`, [WS1_SLUG, WS2_SLUG]);
    await client.query(`DELETE FROM users WHERE org_id=(SELECT id FROM orgs WHERE slug=$1)`, [ORG_SLUG]);
    await client.query(`DELETE FROM users WHERE id IN ($1,$2,$3)`, [ownerId, viewerId, apprId]);
    await client.query(`DELETE FROM orgs WHERE slug=$1`, [ORG_SLUG]);
  } finally {
    client.release();
  }
}

async function cleanupS3Artifacts() {
  if (!orgId) return;
  try {
    const { createRequire } = await import('node:module');
    const require2 = createRequire(import.meta.url);
    let S3ClientCtor, ListObjectsV2Command, DeleteObjectsCommand;
    try {
      ({ S3Client: S3ClientCtor, ListObjectsV2Command, DeleteObjectsCommand } = requireFromConnectors('@aws-sdk/client-s3'));
    } catch {
      ({ S3Client: S3ClientCtor, ListObjectsV2Command, DeleteObjectsCommand } = require2('@aws-sdk/client-s3'));
    }
    const s3 = new S3ClientCtor({
      endpoint: rootEnv.S3_ENDPOINT || 'http://localhost:4566',
      region: rootEnv.S3_REGION || 'us-east-1',
      credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
      forcePathStyle: true,
    });
    let ContinuationToken;
    do {
      const listed = await s3.send(new ListObjectsV2Command({ Bucket: rootEnv.S3_BUCKET || 'doddle-artifacts', Prefix: `orgs/${orgId}/`, ContinuationToken }));
      const objects = (listed.Contents || []).map(o => ({ Key: o.Key }));
      if (objects.length > 0) {
        await s3.send(new DeleteObjectsCommand({ Bucket: rootEnv.S3_BUCKET || 'doddle-artifacts', Delete: { Objects: objects } }));
      }
      ContinuationToken = listed.NextContinuationToken;
    } while (ContinuationToken);
  } catch { /* best-effort */ }
}

async function cleanupCoreOrg() {
  if (!pgPool) return;
  const client = await pgPool.connect();
  try {
    await client.query(`DELETE FROM approvals WHERE requested_by='ac9a588f-595f-4e00-9769-2365de32d473'`);
    await client.query(`DELETE FROM approvals WHERE decided_by='ac9a588f-595f-4e00-9769-2365de32d473'`);
    await client.query(`DELETE FROM orgs WHERE slug='core-org'`);
    await client.query(`DELETE FROM users WHERE id='ac9a588f-595f-4e00-9769-2365de32d473'`);
  } finally {
    client.release();
  }
}

// ---------- valid manifest for custom blueprint ----------
function validManifest() {
  return {
    vertical_slug: 'custom_test_vertical',
    name: 'Custom Test Blueprint',
    version: '1.0.0',
    description: 'A valid manifest',
    roles: [
      { key: 'reader', name: 'Reader', description: 'd', tools: ['web.fetch'] },
      { key: 'writer', name: 'Writer', description: 'd', tools: ['db.write'] },
    ],
    tasks: [
      { key: 'fetch_source', name: 'Fetch Source', description: 'd', role: 'reader', tier: 'M0', tool: 'web.fetch', params_schema: { type: 'object' }, depends_on: [], dep_gate: 'all_succeeded' },
      { key: 'store_data', name: 'Store Data', description: 'd', role: 'writer', tier: 'M1', tool: 'db.write', params_schema: { type: 'object' }, depends_on: ['fetch_source'], dep_gate: 'all_succeeded' },
    ],
    task_dependencies: [{ task_key: 'store_data', depends_on_task_key: 'fetch_source', gate: 'all_succeeded' }],
    default_config: { budget_cap_usd: '10' },
  };
}
function cyclicManifest() {
  return {
    vertical_slug: 'cyclic', name: 'Cyclic', version: '1.0.0', description: 'd',
    roles: [{ key: 'r', name: 'R', description: 'd', tools: [] }],
    tasks: [
      { key: 'a', name: 'A', description: 'd', role: 'r', tier: 'M0', tool: 't', params_schema: {}, depends_on: ['b'], dep_gate: 'all_succeeded' },
      { key: 'b', name: 'B', description: 'd', role: 'r', tier: 'M0', tool: 't', params_schema: {}, depends_on: ['a'], dep_gate: 'all_succeeded' },
    ],
    task_dependencies: [
      { task_key: 'a', depends_on_task_key: 'b', gate: 'all_succeeded' },
      { task_key: 'b', depends_on_task_key: 'a', gate: 'all_succeeded' },
    ],
    default_config: {},
  };
}

describe('Task 2A integration tests', () => {
  let wsId;
  let ws2Id;
  let ownerId = '11111111-1111-4111-8111-111111111111';
  let viewerId = '22222222-2222-4222-8222-222222222222';
  let apprId = '33333333-3333-4333-8333-333333333333';

  before(async () => {
    pgPool = new Pool({ connectionString: DATABASE_URL, max: 10 });
    await seedDatabase().then(s => { wsId = s.wsId; ws2Id = s.ws2Id; orgId = s.orgId; });
    await startServer();
  });

  after(async () => {
    await cleanupDatabase();
    await cleanupS3Artifacts();
    await cleanupCoreOrg();
    await stopServer();
    if (pgPool) await pgPool.end();
  });

  test('WorkspaceVault: ciphertext is encrypted and getSecret decrypts exactly', async () => {
    const { createWorkspaceVault } = await import('../packages/connectors/dist/vault.js');
    const vault = createWorkspaceVault(pgPool, VAULT_MASTER_KEY_HEX);
    const secret = { accessToken: 'secret-token-abc', refreshToken: 'rtok', expiresAt: '2026-01-01', extraHeaders: { k: 'v' } };
    await vault.putSecret(wsId, 'testprovider', secret);
    const { rows } = await pgPool.query(
      `SELECT ciphertext_b64 FROM workspace_secrets WHERE workspace_id=$1 AND provider=$2`, [wsId, 'testprovider']
    );
    assert.ok(rows.length === 1);
    assert.ok(!rows[0].ciphertext_b64.includes('secret-token-abc'), 'plaintext must not appear in ciphertext');
    const dec = await vault.getSecret(wsId, 'testprovider');
    assert.ok(dec);
    assert.equal(dec.accessToken, secret.accessToken);
    assert.equal(dec.refreshToken, secret.refreshToken);
  });

  test('ArtifactStore: ensureBucket, v1+v2 versioning, metadata, signed URL', async () => {
    const { createArtifactStore } = await import('../packages/connectors/dist/artifact-store.js');
    // S3 client via require to reach @aws-sdk/client-s3 (resolved from connectors)
    let S3Client, PutObjectCommand, GetObjectCommand, HeadBucketCommand, CreateBucketCommand, getSignedUrl;
    try {
      ({ S3Client, PutObjectCommand, GetObjectCommand, HeadBucketCommand, CreateBucketCommand, getSignedUrl } = requireFromConnectors('@aws-sdk/client-s3'));
    } catch {
      ({ S3Client, PutObjectCommand, GetObjectCommand, HeadBucketCommand, CreateBucketCommand, getSignedUrl } = require2('@aws-sdk/client-s3'));
    }
    const artifactStore = createArtifactStore({
      s3Client: new S3Client({
        endpoint: rootEnv.S3_ENDPOINT || 'http://localhost:4566',
        region: rootEnv.S3_REGION || 'us-east-1',
        credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
        forcePathStyle: true,
      }),
      bucket: 'doddle-artifacts',
      db: pgPool,
    });
    await artifactStore.ensureBucket();

    // create project id from DB (we stored in module scope? need it) - fetch project for wsId
    const client = await pgPool.connect();
    const projRows = await client.query(`SELECT p.id FROM projects p JOIN workspaces w ON w.id=p.workspace_id WHERE w.slug=$1`, [WS1_SLUG]);
    const projectId = projRows.rows[0].id;
    const projectIdRef = projectId; // keep
    client.release();

    const w1 = await artifactStore.writeVersionedArtifact({ projectId: projectId, taskId: null, artifactType: 'report', payload: Buffer.from('payload-v1') });
    assert.equal(w1.version, 1);
    const w2 = await artifactStore.writeVersionedArtifact({ projectId: projectId, taskId: null, artifactType: 'report', payload: Buffer.from('payload-v2'), existingArtifactId: w1.id });
    assert.equal(w2.version, 2);
    // metadata in DB (both versions share the same artifact id = w1.id)
    const meta = await pgPool.query(`SELECT version, sha256_fingerprint FROM artifacts WHERE id=$1 ORDER BY version`, [w1.id]);
    assert.equal(meta.rows.length, 2);
    assert.equal(meta.rows[0].version, 1);
    assert.equal(meta.rows[1].version, 2);
    // signed URL
    const url = await artifactStore.createSignedReadUrl(w1.storage_key, 3600);
    const res = await fetch(url);
    assert.ok(res.status >= 200 && res.status < 300, `signed url status ${res.status}`);
    ARTIFACT_ID = w1.id;
  });

  test('Fail-closed MCP tool classification via loadMcpToolsIntoRegistry', async () => {
    const { createWorkspaceVault } = await import('../packages/connectors/dist/vault.js');
    const { loadMcpToolsIntoRegistry, closeAllMcpClients } = await import('../packages/connectors/dist/mcp-bridge.js');
    const vault = createWorkspaceVault(pgPool, VAULT_MASTER_KEY_HEX);
    await vault.putSecret(wsId, 'mcp.testns', { accessToken: 'tok', refreshToken: undefined, expiresAt: undefined, extraHeaders: undefined });

    // mock MCP HTTP server
    const http = await import('node:http');
    const mockServer = http.createServer((req, res) => {
      if (req.method === 'GET') { res.statusCode = 405; res.end(); return; }
      if (req.method !== 'POST') { res.statusCode = 405; res.end(); return; }
      let body = '';
      req.on('data', c => body += c);
      req.on('end', () => {
        try {
          const msg = JSON.parse(body);
          let result;
          if (msg.method === 'initialize') {
            result = { protocolVersion: '2025-06-18', capabilities: { tools: {} }, serverInfo: { name: 'mock', version: '1.0.0' } };
          } else if (msg.method === 'tools/list') {
            result = { tools: [
              { name: 'read_only_tool', description: 'ro', inputSchema: { type: 'object' } },
              { name: 'unlisted_tool', description: 'un', inputSchema: { type: 'object' } },
            ] };
          } else {
            result = undefined;
          }
          const response = { jsonrpc: '2.0', id: msg.id, ...(result ? { result } : { error: { code: -32601, message: 'no' } }) };
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify(response));
        } catch (e) { res.statusCode = 400; res.end(); }
      });
    });
    await new Promise(r => mockServer.listen(0, '127.0.0.1', r));
    const port = mockServer.address().port;

    const registry = new Map();
    await loadMcpToolsIntoRegistry({
      registry,
      vault,
      workspaceId: wsId,
      server: { namespace: 'testns', url: `http://127.0.0.1:${port}`, tierOverrides: { 'read_only_tool': 'M0' } },
    });
    const ro = registry.get('testns.read_only_tool');
    const unlisted = registry.get('testns.unlisted_tool');
    assert.ok(ro, 'read_only_tool registered');
    assert.equal(ro.tier, 'M0');
    assert.ok(unlisted, 'unlisted_tool registered');
    assert.equal(unlisted.tier, 'M3', `unlisted_tool must default to M3, got ${unlisted.tier}`);
    // cleanup
    await closeAllMcpClients();
    await new Promise(r => mockServer.close(r));
  });

  test('SLA sweeper: warn at 75% and auto-reject at 100%, then idempotent', async () => {
    const { sweepExpiredApprovals } = await import('../packages/kernel/dist/sla-sweeper.js');
    const client = await pgPool.connect();
    // find seeded run and te
    const runRow = await client.query(`SELECT r.id, r.project_id FROM runs r JOIN projects p ON p.id=r.project_id JOIN workspaces w ON w.id=p.workspace_id WHERE w.slug=$1`, [WS1_SLUG]);
    const runId = runRow.rows[0].id;
    const teRow = await client.query(`SELECT id FROM tool_executions WHERE run_id=$1`, [runId]);
    const teId = teRow.rows[0].id;
    // create two approvals: one 75% (created 80 min ago, expires in 20 min) and one expired (created 12h ago, expired 5h ago)
    const nowMs = Date.now();
    const min = 60 * 1000, hour = 60 * min;
    // A75: sla_expires_at = now + 20min, created_at = now - 80min → should be warned
    await client.query(
      `INSERT INTO approvals (run_id, tool_execution_id, kind, title, description, preview_hash, preview_json, requested_by, status, sla_expires_at, sla_warned_at, created_at, updated_at) VALUES ($1,$2,'m3_action','A75','d',$3,$4::jsonb,$5,'pending',$6,$7,$8,NOW())`,
      [runId, teId, 'deadbeef', JSON.stringify({ a: 1 }), apprId, new Date(nowMs + 20 * min), null, new Date(nowMs - 80 * min)]
    );
    // Aexp: sla_expires_at = now - 12h, created_at = now - 14h → should be expired
    await client.query(
      `INSERT INTO approvals (run_id, tool_execution_id, kind, title, description, preview_hash, preview_json, requested_by, status, sla_expires_at, sla_warned_at, created_at, updated_at) VALUES ($1,$2,'m3_action','Aexp','d',$3,$4::jsonb,$5,'pending',$6,$7,$8,NOW())`,
      [runId, teId, 'deadbeef', JSON.stringify({ b: 2 }), apprId, new Date(nowMs - 12 * hour), null, new Date(nowMs - 14 * hour)]
    );
    client.release();

    const result = await sweepExpiredApprovals(pgPool);
    assert.equal(result.warned, 2, `expected 2 warned, got ${result.warned}`);
    assert.equal(result.expired, 1, `expected 1 expired, got ${result.expired}`);
    // verify
    const { rows: warned } = await pgPool.query(`SELECT sla_warned_at FROM approvals WHERE title='A75'`);
    assert.ok(warned[0].sla_warned_at !== null, 'A75 should be warned');
    const { rows: exp } = await pgPool.query(`SELECT status, decision_reason FROM approvals WHERE title='Aexp'`);
    assert.equal(exp[0].status, 'rejected');
    assert.ok((exp[0].decision_reason||'').includes('auto-rejected'));
    // tool execution failed
    const teStatus = await pgPool.query(`SELECT status FROM tool_executions WHERE id=$1`, [teId]);
    assert.equal(teStatus.rows[0].status, 'failed');
    // run failed
    const runStatus = await pgPool.query(`SELECT status FROM runs WHERE id=$1`, [runId]);
    assert.equal(runStatus.rows[0].status, 'failed');
    // second sweep: no more
    const result2 = await sweepExpiredApprovals(pgPool);
    assert.equal(result2.warned, 0);
    assert.equal(result2.expired, 0);
  });

  test('HTTP auth/RBAC/secrets/artifact URL clamping', async () => {
    // create tokens
    process.env.JWT_SECRET = JWT_SECRET;
    const ownerToken = createToken({ userId: ownerId, orgId: 'x', role: 'owner', email: 'o@x' }, 3600);
    const viewerToken = createToken({ userId: viewerId, orgId: 'x', role: 'viewer', email: 'v@x' }, 3600);

    // unauth
    let r = await api('GET', 'http://localhost:3991/api/v1/auth/me');
    assert.equal(r.status, 401);
    // x-dev-user-id with DEV_AUTH=0 -> 401
    r = await api('GET', 'http://localhost:3991/api/v1/auth/me', { headers: { 'x-dev-user-id': viewerId } });
    assert.equal(r.status, 401, 'dev bypass disabled: should be 401');
    // Bearer owner -> 200
    r = await api('GET', 'http://localhost:3991/api/v1/auth/me', { token: ownerToken });
    assert.equal(r.status, 200);
    assert.equal(r.body.userId, ownerId);
    // refresh
    r = await api('POST', 'http://localhost:3991/api/v1/auth/refresh', { token: ownerToken });
    assert.equal(r.status, 200);
    assert.ok(r.body.accessToken);
    // secrets PUT as viewer -> 403
    r = await api('PUT', `http://localhost:3991/api/v1/workspaces/${wsId}/secrets/provider-x`, { token: viewerToken, body: { secret: { accessToken: 'x' } } });
    assert.equal(r.status, 403);
    // secrets PUT as owner -> 200, response must not echo secret
    r = await api('PUT', `http://localhost:3991/api/v1/workspaces/${wsId}/secrets/provider-x`, { token: ownerToken, body: { secret: { accessToken: 'supersecret' } } });
    assert.equal(r.status, 200);
    assert.ok(!JSON.stringify(r.body).includes('supersecret'), 'response must not echo secret');
    // artifact url with expiresIn=999999 -> clamped to 3600
    // need an artifact id: get from previous test's artifact
    r = await api('GET', `http://localhost:3991/api/v1/artifacts/${ARTIFACT_ID}/url?expiresIn=999999`, { token: ownerToken });
    assert.equal(r.status, 200);
    assert.equal(r.body.expiresIn, 3600, `expected clamped to 3600, got ${r.body.expiresIn}`);
    assert.ok(typeof r.body.url === 'string' && r.body.url.includes('http'));
  });

  test('Custom blueprints: 403 viewer, 400 cyclic, 201 valid, 409 duplicate; GET list; cross-tenant launch 404; launch ok; decide approval', async () => {
    const ownerToken = createToken({ userId: ownerId, orgId: 'x', role: 'owner', email: 'o@x' }, 3600);
    const viewerToken = createToken({ userId: viewerId, orgId: 'x', role: 'viewer', email: 'v@x' }, 3600);
    const base = `http://localhost:3991/api/v1/workspaces/${wsId}/blueprints`;
    // viewer -> 403
    let r = await api('POST', base, { token: viewerToken, body: { key: 'bp1', version: '1.0.0', manifest: validManifest() } });
    assert.equal(r.status, 403);
    // cyclic -> 400
    r = await api('POST', base, { token: ownerToken, body: { key: 'bp_cyc', version: '1.0.0', manifest: cyclicManifest() } });
    assert.equal(r.status, 400);
    // valid -> 201
    r = await api('POST', base, { token: ownerToken, body: { key: 'custom_bp', version: '1.0.0', manifest: validManifest() } });
    assert.equal(r.status, 201, `expected 201, got ${r.status}: ${JSON.stringify(r.body)}`);
    // duplicate -> 409
    r = await api('POST', base, { token: ownerToken, body: { key: 'custom_bp', version: '1.0.0', manifest: validManifest() } });
    assert.equal(r.status, 409);
    // GET /api/v1/blueprints includes it
    r = await api('GET', 'http://localhost:3991/api/v1/blueprints', { token: ownerToken });
    assert.equal(r.status, 200);
    assert.ok(Array.isArray(r.body.blueprints));
    assert.ok(r.body.blueprints.some(b => b.key === 'custom_bp'), 'custom_bp should be listed');
    // cross-tenant launch: launch custom_bp with ws2Id (workspace without it)
    r = await api('POST', 'http://localhost:3991/api/v1/projects/launch', { token: ownerToken, body: { blueprintKey: 'custom_bp', workspaceId: ws2Id } });
    assert.equal(r.status, 404, `cross-tenant launch should 404, got ${r.status}: ${JSON.stringify(r.body)}`);
    // launch in own workspace -> 200
    r = await api('POST', 'http://localhost:3991/api/v1/projects/launch', { token: ownerToken, body: { blueprintKey: 'custom_bp', workspaceId: wsId } });
    assert.equal(r.status, 200, `launch should be 200, got ${r.status}: ${JSON.stringify(r.body)}`);
    assert.ok(r.body.projectId);
    assert.ok(r.body.runId);
    // decide approval: create an approval with correct preview hash first.
    // Find any run in this workspace that has a tool execution (seeded run)
    const client = await pgPool.connect();
    const teRow = await client.query(`SELECT te.id AS te_id, te.run_id FROM tool_executions te JOIN runs r ON r.id=te.run_id JOIN projects p ON p.id=r.project_id JOIN workspaces w ON w.id=p.workspace_id WHERE w.slug=$1 LIMIT 1`, [WS1_SLUG]);
    const teId = teRow.rows[0].te_id;
    const runId = teRow.rows[0].run_id;
    const previewObj = { to: 'a@b.c', subject: 'S', body: 'B' };
    const ph = previewHashFor(previewObj);
    await client.query(
      `INSERT INTO approvals (run_id, tool_execution_id, kind, title, description, preview_hash, preview_json, requested_by, status, sla_expires_at, sla_warned_at, created_at, updated_at) VALUES ($1,$2,'m3_action','Dec','d',$3,$4::jsonb,$5,'pending',NULL,NULL,NOW(),NOW())`,
      [runId, teId, ph, JSON.stringify(previewObj), apprId]
    );
    // approval id
    const appr = await client.query(`SELECT id FROM approvals WHERE requested_by=$1 AND title='Dec'`, [apprId]);
    const approvalId = appr.rows[0].id;
    client.release();

    // unauth decide -> 401
    r = await api('POST', `http://localhost:3991/api/v1/approvals/${approvalId}/decide`, { body: { decision: 'approved', submittedPreviewJson: previewObj } });
    assert.equal(r.status, 401);
    // viewer -> 403
    r = await api('POST', `http://localhost:3991/api/v1/approvals/${approvalId}/decide`, { token: viewerToken, body: { decision: 'approved', submittedPreviewJson: previewObj } });
    assert.equal(r.status, 403);
    // need approver token
    const apprToken = createToken({ userId: apprId, orgId: 'x', role: 'approver', email: 'a@x' }, 3600);
    r = await api('POST', `http://localhost:3991/api/v1/approvals/${approvalId}/decide`, { token: apprToken, body: { decision: 'approved', submittedPreviewJson: { to: 'wrong' } } });
    assert.equal(r.status, 409);
    // correct -> 200, status updated
    r = await api('POST', `http://localhost:3991/api/v1/approvals/${approvalId}/decide`, { token: apprToken, body: { decision: 'approved', submittedPreviewJson: previewObj } });
    assert.equal(r.status, 200, `decide should be 200, got ${r.status}: ${JSON.stringify(r.body)}`);
    assert.equal(r.body.ok, true);
    // verify DB status
    const client2 = await pgPool.connect();
    const st = await client2.query(`SELECT status FROM approvals WHERE id=$1`, [approvalId]);
    assert.equal(st.rows[0].status, 'approved');
    client2.release();
  });

  test('Auth login & refresh flow (POST /api/v1/auth/login, /api/v1/auth/refresh, /api/v1/auth/me)', async () => {
    // Set a password_hash on the seeded owner user
    const password = 'TestPass123!';
    const passwordHash = hashPassword(password);
    const client = await pgPool.connect();
    await client.query(`UPDATE users SET password_hash=$1 WHERE id=$2`, [passwordHash, ownerId]);
    client.release();

    const base = 'http://localhost:3991/api/v1/auth';

    // Missing fields -> 400
    let r = await api('POST', `${base}/login`, { body: {} });
    assert.equal(r.status, 400, `expected 400 for missing fields, got ${r.status}`);
    r = await api('POST', `${base}/login`, { body: { email: 'only-email' } });
    assert.equal(r.status, 400, `expected 400 for missing password, got ${r.status}`);
    r = await api('POST', `${base}/login`, { body: { password: 'only-pass' } });
    assert.equal(r.status, 400, `expected 400 for missing email, got ${r.status}`);

    // Wrong password -> 401
    r = await api('POST', `${base}/login`, { body: { email: `${ownerId}@x.com`, password: 'WrongPass' } });
    assert.equal(r.status, 401, `expected 401 for wrong password, got ${r.status}: ${JSON.stringify(r.body)}`);

    // Valid credentials -> 200 with tokens and workspaces, NO password_hash
    r = await api('POST', `${base}/login`, { body: { email: `${ownerId}@x.com`, password } });
    assert.equal(r.status, 200, `expected 200 for valid login, got ${r.status}: ${JSON.stringify(r.body)}`);
    assert.ok(r.body.accessToken, 'accessToken must be present');
    assert.ok(r.body.refreshToken, 'refreshToken must be present');
    assert.ok(r.body.user, 'user object must be present');
    assert.equal(r.body.user.userId, ownerId);
    assert.ok(Array.isArray(r.body.user.workspaces), 'user.workspaces must be array');
    assert.ok(r.body.user.workspaces.length > 0, 'user must have at least one workspace');
    assert.ok(!r.body.user.password_hash, 'password_hash must NOT be in user object');

    // Refresh with valid refreshToken (no Authorization header) -> 200 with fresh tokens
    const refreshToken = r.body.refreshToken;
    r = await api('POST', `${base}/refresh`, { body: { refreshToken } });
    assert.equal(r.status, 200, `expected 200 for valid refresh, got ${r.status}: ${JSON.stringify(r.body)}`);
    assert.ok(r.body.accessToken, 'new accessToken must be present');
    assert.ok(r.body.refreshToken, 'new refreshToken must be present');
    assert.notEqual(r.body.accessToken, refreshToken, 'new accessToken must differ from old refreshToken');
    const newAccessToken = r.body.accessToken;
    const newRefreshToken = r.body.refreshToken;

    // Refresh with accessToken passed as refreshToken -> 401
    r = await api('POST', `${base}/refresh`, { body: { refreshToken: newAccessToken } });
    assert.equal(r.status, 401, `expected 401 when passing accessToken as refreshToken, got ${r.status}`);

    // GET /auth/me with refreshed accessToken -> 200
    r = await api('GET', `${base}/me`, { token: newAccessToken });
    assert.equal(r.status, 200, `expected 200 for /me with refreshed token, got ${r.status}: ${JSON.stringify(r.body)}`);
    assert.equal(r.body.userId, ownerId);
  });

  test('Operator console endpoints, workspace filtering & viewer RBAC', async () => {
    const ownerToken = createToken({ userId: ownerId, orgId: 'x', role: 'owner', email: 'o@x' }, 3600);
    const viewerToken = createToken({ userId: viewerId, orgId: 'x', role: 'viewer', email: 'v@x' }, 3600);
    const base = `http://localhost:3991/api/v1`;

    // ---- Secrets: PUT as owner -> GET as viewer returns metadata only (no ciphertext) ----
    let r = await api('PUT', `${base}/workspaces/${wsId}/secrets/test-provider`, { token: ownerToken, body: { secret: { accessToken: 'super-secret-value', refreshToken: 'refresh-xyz' } } });
    assert.equal(r.status, 200, `PUT secret as owner -> 200, got ${r.status}: ${JSON.stringify(r.body)}`);

    r = await api('GET', `${base}/workspaces/${wsId}/secrets`, { token: viewerToken });
    assert.equal(r.status, 200, `GET secrets as viewer -> 200, got ${r.status}: ${JSON.stringify(r.body)}`);
    assert.ok(Array.isArray(r.body.secrets));
    assert.ok(r.body.secrets.some(s => s.provider === 'test-provider'), 'secret provider must be listed');
    // Ensure NO ciphertext or secret values leaked
    const json = JSON.stringify(r.body);
    assert.ok(!json.includes('super-secret-value'), 'secret value must not be in response');
    assert.ok(!json.includes('refresh-xyz'), 'refresh token must not be in response');
    assert.ok(!json.includes('ciphertext'), 'ciphertext must not be in response');

    // DELETE as viewer -> 403
    r = await api('DELETE', `${base}/workspaces/${wsId}/secrets/test-provider`, { token: viewerToken });
    assert.equal(r.status, 403, `DELETE secret as viewer -> 403, got ${r.status}`);

    // DELETE as owner -> 200
    r = await api('DELETE', `${base}/workspaces/${wsId}/secrets/test-provider`, { token: ownerToken });
    assert.equal(r.status, 200, `DELETE secret as owner -> 200, got ${r.status}: ${JSON.stringify(r.body)}`);

    // Second DELETE -> 404
    r = await api('DELETE', `${base}/workspaces/${wsId}/secrets/test-provider`, { token: ownerToken });
    assert.equal(r.status, 404, `DELETE secret again -> 404, got ${r.status}`);

    // ---- Artifacts & Workspace Project Filter ----
    r = await api('GET', `${base}/workspaces/${wsId}/artifacts`, { token: ownerToken });
    assert.equal(r.status, 200, `GET workspace artifacts -> 200, got ${r.status}: ${JSON.stringify(r.body)}`);
    assert.ok(Array.isArray(r.body.artifacts));

    // projectId=not-a-uuid -> 400
    r = await api('GET', `${base}/workspaces/${wsId}/artifacts?projectId=not-a-uuid`, { token: ownerToken });
    assert.equal(r.status, 400, `GET artifacts with invalid projectId -> 400, got ${r.status}`);

    // Workspace projects filter
    r = await api('GET', `${base}/projects?workspaceId=${wsId}`, { token: ownerToken });
    assert.equal(r.status, 200, `GET projects with workspaceId -> 200, got ${r.status}: ${JSON.stringify(r.body)}`);
    assert.ok(Array.isArray(r.body.projects));
    for (const p of r.body.projects) {
      assert.equal(p.workspace_id, wsId, `all returned projects must have workspace_id=${wsId}`);
    }

    // workspaceId=not-a-uuid -> 400
    r = await api('GET', `${base}/projects?workspaceId=not-a-uuid`, { token: ownerToken });
    assert.equal(r.status, 400, `GET projects with invalid workspaceId -> 400, got ${r.status}`);

    // ---- Approvals List & Launch RBAC ----
    r = await api('GET', `${base}/workspaces/${wsId}/approvals?status=pending`, { token: viewerToken });
    assert.equal(r.status, 200, `GET approvals as viewer -> 200, got ${r.status}: ${JSON.stringify(r.body)}`);
    assert.ok(Array.isArray(r.body.approvals));

    // Launch as viewer -> 403
    // Need a blueprint key that exists in this workspace
    r = await api('GET', `${base}/blueprints`, { token: ownerToken });
    const bp = r.body.blueprints.find(b => b.workspace_id === wsId || !b.workspace_id);
    if (bp) {
      r = await api('POST', `${base}/projects/launch`, { token: viewerToken, body: { blueprintKey: bp.key, workspaceId: wsId } });
      assert.equal(r.status, 403, `POST launch as viewer -> 403, got ${r.status}: ${JSON.stringify(r.body)}`);
      assert.ok(r.body.error && r.body.error.includes('read-only'));
    }

    // ---- Dashboard HTML smoke check ----
    r = await api('GET', 'http://localhost:3991/', { token: ownerToken });
    assert.equal(r.status, 200, `GET / dashboard -> 200, got ${r.status}`);
    const html = typeof r.body === 'string' ? r.body : JSON.stringify(r.body);
    assert.ok(html.includes('loginForm'), 'dashboard HTML must contain loginForm');
    assert.ok(html.includes('readonlyBanner'), 'dashboard HTML must contain readonlyBanner');
    assert.ok(!html.includes('x-dev-user-id'), 'dashboard must NOT contain x-dev-user-id');
    assert.ok(!html.includes('DEV_APPROVER_ID'), 'dashboard must NOT contain DEV_APPROVER_ID');
  });
});
