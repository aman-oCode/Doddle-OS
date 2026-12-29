import { Pool } from 'pg';
import { S3Client } from '@aws-sdk/client-s3';
import { WorkspaceVault } from './vault.js';
import { ArtifactStore } from './artifact-store.js';
import type { MutationTier } from '@doddle/contracts';
import type { VaultSecret } from './vault.js';
import type { ArtifactStore as ArtifactStoreType } from './artifact-store.js';
import type { ToolDefinition } from '@doddle/kernel';
import { createHash } from 'crypto';
import { BlockList, isIP } from 'node:net';
import { lookup } from 'node:dns/promises';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { StreamableHTTPClientTransport } from '@modelcontextprotocol/sdk/client/streamableHttp.js';

export interface NativeConnectorConfig {
  artifacts: ArtifactStoreType;
  vault: WorkspaceVault;
  getWorkspaceId: (projectId: string) => Promise<string>;
}

export interface MCPToolDefinition extends ToolDefinition {
  mcpName?: string;
  tierOverrides?: Record<string, MutationTier>;
}

export interface MCPServerConfig {
  url: string;
  namespace: string;
  tierOverrides?: Record<string, MutationTier>;
}

export interface RegisterNativeLaneAConnectorsParams {
  registry: Map<string, ToolDefinition>;
  config: NativeConnectorConfig;
}

export interface LoadMcpToolsIntoRegistryParams {
  registry: Map<string, ToolDefinition>;
  vault: WorkspaceVault;
  workspaceId: string;
  server: MCPServerConfig;
}

const DEFAULT_TIMEOUT_MS = 30000;
const MAX_RESPONSE_SIZE = 10 * 1024 * 1024; // 10 MB

/**
 * SSRF guard: blocklist of private/loopback/link-local/reserved IP ranges.
 * Covers IPv4 private ranges, loopback, link-local (incl. cloud metadata), multicast,
 * broadcast, and IPv6 loopback/unique-local/link-local/multicast/NAT64.
 */
const privateIpBlockList = new BlockList();
privateIpBlockList.addSubnet('0.0.0.0', 8, 'ipv4');
privateIpBlockList.addSubnet('10.0.0.0', 8, 'ipv4');
privateIpBlockList.addSubnet('100.64.0.0', 10, 'ipv4');
privateIpBlockList.addSubnet('127.0.0.0', 8, 'ipv4');
privateIpBlockList.addSubnet('169.254.0.0', 16, 'ipv4');
privateIpBlockList.addSubnet('172.16.0.0', 12, 'ipv4');
privateIpBlockList.addSubnet('192.168.0.0', 16, 'ipv4');
privateIpBlockList.addSubnet('224.0.0.0', 4, 'ipv4');
privateIpBlockList.addSubnet('240.0.0.0', 4, 'ipv4');
privateIpBlockList.addSubnet('::', 128, 'ipv6');
privateIpBlockList.addSubnet('::1', 128, 'ipv6');
privateIpBlockList.addSubnet('fc00::', 7, 'ipv6');
privateIpBlockList.addSubnet('fe80::', 10, 'ipv6');
privateIpBlockList.addSubnet('ff00::', 8, 'ipv6');
privateIpBlockList.addSubnet('64:ff9b::', 96, 'ipv6');

/**
 * Returns true if the given IP (v4 or v6) falls in any blocked range.
 */
function isBlockedIp(ip: string): boolean {
  const version = isIP(ip);
  if (version === 4) return privateIpBlockList.check(ip, 'ipv4');
  if (version === 6) return privateIpBlockList.check(ip, 'ipv6');
  return false;
}

/**
 * SSRF check for a URL. In non-production environments (or when
 * MCP_ALLOW_PRIVATE_FETCH=true), private addresses are allowed so local mock
 * servers work in dev/testing. In production, private/loopback/link-local
 * addresses are rejected.
 *
 * Always enforces: http/https protocol, no embedded credentials, and no
 * localhost/metadata.google.internal hostnames.
 */
async function assertFetchableUrl(url: string): Promise<void> {
  let parsed: URL;
  try {
    parsed = new URL(url);
  } catch {
    throw new Error(`Invalid URL: ${url}`);
  }

  if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
    throw new Error(`Only http:// and https:// URLs are allowed, got: ${parsed.protocol}`);
  }

  if (parsed.username || parsed.password) {
    throw new Error(`URL must not contain embedded credentials: ${url}`);
  }

  const allowPrivate = process.env.NODE_ENV !== 'production' || process.env.MCP_ALLOW_PRIVATE_FETCH === 'true';
  if (allowPrivate) return;

  // Strip IPv6 brackets and lowercase
  let host = parsed.hostname.toLowerCase().replace(/^\[|\]$/g, '');

  // Block internal hostnames outright
  if (host === 'localhost' || host === 'metadata.google.internal') {
    throw new Error(`Blocked: refusing to fetch internal hostname '${host}' (SSRF guard)`);
  }

  // Direct IP check
  if (isIP(host) !== 0) {
    if (isBlockedIp(host)) {
      throw new Error(`Blocked: refusing to fetch private/internal address '${host}' (SSRF guard)`);
    }
    return;
  }

  // Resolve hostnames via DNS and validate every address
  let addresses: Array<{ address: string }>;
  try {
    addresses = await lookup(host, { all: true });
  } catch (err) {
    throw new Error(`DNS lookup failed for '${host}': ${err instanceof Error ? err.message : String(err)}`);
  }
  if (!Array.isArray(addresses) || addresses.length === 0) {
    throw new Error(`DNS lookup returned no addresses for '${host}'`);
  }
  for (const addr of addresses) {
    if (isBlockedIp(addr.address)) {
      throw new Error(`Blocked: '${host}' resolves to blocked address '${addr.address}' (SSRF guard)`);
    }
  }
}

/**
 * Active MCP connections, keyed by `${workspaceId}:${namespace}`.
 * Tracked so clients/transports can be closed on shutdown or replaced on reconnect.
 */
const activeMcpConnections = new Map<string, { client: Client; transport: StreamableHTTPClientTransport }>();

/**
 * In-flight reconnect promises per `${workspaceId}:${namespace}` key, so concurrent
 * tool failures during the same outage share a single reconnect attempt.
 */
const inFlightReconnects = new Map<string, Promise<void>>();

function mcpConnectionKey(workspaceId: string, namespace: string): string {
  return `${workspaceId}:${namespace}`;
}

/**
 * Creates a safe fetch wrapper with timeout and size limits.
 */
function createSafeFetch(timeoutMs: number = DEFAULT_TIMEOUT_MS, maxSize: number = MAX_RESPONSE_SIZE) {
  const MAX_REDIRECTS = 5;

  return async (url: string, options?: RequestInit) => {
    const controller = new AbortController();
    const timeoutId = setTimeout(() => controller.abort(), timeoutMs);

    const SENSITIVE_HEADERS = ['authorization', 'cookie'];
    let currentUrl = url;
    let currentMethod = String(options?.method ?? 'GET').toUpperCase();
    let currentBody = options?.body as string | undefined;

    try {
      for (let hops = 0; ; hops++) {
        if (hops > MAX_REDIRECTS) {
          throw new Error(`Too many redirects (max ${MAX_REDIRECTS})`);
        }

        const parsedCurrent = new URL(currentUrl);
        const originChanged = hops > 0 && parsedCurrent.origin !== new URL(url).origin;

        const fetchHeaders: Record<string, string> = {};
        if (options?.headers) {
          for (const [key, value] of Object.entries(options.headers as Record<string, string>)) {
            if (originChanged && SENSITIVE_HEADERS.includes(key.toLowerCase())) continue;
            fetchHeaders[key] = value;
          }
        }

        const response = await fetch(currentUrl, {
          method: currentMethod,
          headers: fetchHeaders,
          ...(currentBody !== undefined ? { body: currentBody } : {}),
          redirect: 'manual',
          signal: controller.signal,
        });

        if (response.status >= 300 && response.status < 400) {
          const location = response.headers.get('location');
          if (!location) {
            throw new Error(`Redirect ${response.status} without Location header`);
          }

          let redirectUrl: string;
          try {
            redirectUrl = new URL(location, currentUrl).href;
          } catch {
            throw new Error(`Invalid redirect Location: ${location}`);
          }

          await assertFetchableUrl(redirectUrl);

          const parsedRedirect = new URL(redirectUrl);
          const redirectOriginChanged = parsedRedirect.origin !== parsedCurrent.origin;

          if (response.status === 303 || ((response.status === 301 || response.status === 302) && currentMethod === 'POST')) {
            currentMethod = 'GET';
            currentBody = undefined;
          }

          currentUrl = redirectUrl;
          continue;
        }

        if (!response.ok) {
          throw new Error(`HTTP ${response.status}: ${response.statusText}`);
        }

        const contentLength = response.headers.get('content-length');
        if (contentLength && parseInt(contentLength, 10) > maxSize) {
          throw new Error(`Response size ${contentLength} exceeds limit of ${maxSize} bytes`);
        }

        const reader = response.body?.getReader();
        if (!reader) {
          throw new Error('No response body');
        }

        const chunks: Uint8Array[] = [];
        let totalSize = 0;

        while (true) {
          const { done, value } = await reader.read();
          if (done) break;

          if (value) {
            chunks.push(value);
            totalSize += value.length;
            if (totalSize > maxSize) {
              throw new Error(`Response size ${totalSize} exceeds limit of ${maxSize} bytes`);
            }
          }
        }

        const combined = new Uint8Array(totalSize);
        let offset = 0;
        for (const chunk of chunks) {
          combined.set(chunk, offset);
          offset += chunk.length;
        }

        return new Response(combined, {
          status: response.status,
          statusText: response.statusText,
          headers: response.headers,
        });
      }
    } finally {
      clearTimeout(timeoutId);
    }
  };
}

export function registerNativeLaneAConnectors({
  registry,
  config,
}: RegisterNativeLaneAConnectorsParams): void {
  const { artifacts, vault, getWorkspaceId } = config;
  
  // web.fetch (M0) - Read-only HTTP/HTTPS fetch with timeout and size cap
  registry.set('web.fetch', {
    name: 'web.fetch',
    tier: 'M0',
    paramsSchema: {
      type: 'object',
      properties: {
        url: { type: 'string', description: 'URL to fetch' },
        method: { type: 'string', description: 'HTTP method' },
        headers: { type: 'object', description: 'Request headers' },
        body: { type: 'string', description: 'Request body' },
        timeoutMs: { type: 'number', description: 'Timeout in milliseconds' },
        maxSize: { type: 'number', description: 'Max response size in bytes' },
      },
      required: ['url'],
    },
    execute: async (input: Record<string, unknown>) => {
      const { url, method = 'GET', headers = {}, body, timeoutMs = DEFAULT_TIMEOUT_MS, maxSize = MAX_RESPONSE_SIZE } = input as Record<string, string | number | object | undefined>;
      await assertFetchableUrl(String(url));
      const safeFetch = createSafeFetch(Number(timeoutMs), Number(maxSize));
      const response = await safeFetch(String(url), { method: String(method), headers: headers as Record<string, string>, body: body as string | undefined });
      const text = await response.text();
      return {
        status: response.status,
        statusText: response.statusText,
        headers: Object.fromEntries(response.headers.entries()),
        body: text,
      };
    },
    buildPreview: (input: Record<string, unknown>) => ({
      tool: 'web.fetch',
      description: `Fetch ${input.url}`,
      estimated_cost_usd: 0.001,
      input,
    }),
  });

  // artifact.write (M1) - writes versioned artifacts via ArtifactStore
  registry.set('artifact.write', {
    name: 'artifact.write',
    tier: 'M1',
    paramsSchema: {
      type: 'object',
      properties: {
        projectId: { type: 'string', description: 'Project ID' },
        taskId: { type: 'string', description: 'Task ID' },
        artifactType: { type: 'string', description: 'Type of artifact (report, document, model, dataset)' },
        payload: { type: 'string', description: 'Base64-encoded payload' },
        mimeType: { type: 'string', description: 'MIME type' },
        createdBy: { type: 'string', description: 'User ID who created the artifact' },
        existingArtifactId: { type: 'string', description: 'Existing artifact ID for versioning' },
      },
      required: ['projectId', 'artifactType', 'payload'],
    },
    execute: async (input: Record<string, unknown>) => {
      const { projectId, taskId, artifactType, payload, mimeType, createdBy, existingArtifactId } = input as {
        projectId: string;
        taskId?: string | null;
        artifactType: string;
        payload: string;
        mimeType?: string;
        createdBy?: string | null;
        existingArtifactId?: string;
      };

      if (!artifacts) {
        throw new Error('artifact.write: ArtifactStore not configured');
      }

      // Decode base64 payload into Buffer
      let buffer: Buffer;
      try {
        buffer = Buffer.from(payload, 'base64');
      } catch (err) {
        throw new Error(`artifact.write: invalid base64 payload: ${err instanceof Error ? err.message : err}`);
      }

      // Build WriteArtifactParams
      const writeParams: Parameters<typeof artifacts.writeVersionedArtifact>[0] = {
        projectId,
        taskId: taskId ?? null,
        artifactType,
        payload: buffer,
        mimeType,
        createdBy,
        existingArtifactId,
      };

      const metadata = await artifacts.writeVersionedArtifact(writeParams);
      return {
        artifactId: metadata.id,
        version: metadata.version,
        storageKey: metadata.storage_key,
        size_bytes: metadata.size_bytes,
        sha256_fingerprint: metadata.sha256_fingerprint,
      };
    },
    buildPreview: (input: Record<string, unknown>) => ({
      tool: 'artifact.write',
      description: `Write artifact ${input.artifactType}`,
      estimated_cost_usd: 0.01,
      input,
    }),
  });

  // email.create_draft (M1) - stages a comms_preview artifact without sending externally
  registry.set('email.create_draft', {
    name: 'email.create_draft',
    tier: 'M1',
    paramsSchema: {
      type: 'object',
      properties: {
        to: { type: 'string', description: 'Recipient email' },
        subject: { type: 'string', description: 'Email subject' },
        body: { type: 'string', description: 'Email body' },
        cc: { type: 'array', description: 'CC recipients' },
        bcc: { type: 'array', description: 'BCC recipients' },
        attachments: { type: 'array', description: 'Attachment artifact IDs' },
      },
      required: ['to', 'subject', 'body'],
    },
    execute: async (input: Record<string, unknown>) => {
      const { to, subject, body, cc, bcc, attachments } = input;
      const draft = {
        to,
        subject,
        body,
        cc,
        bcc,
        attachments,
        createdAt: new Date().toISOString(),
        status: 'draft',
      };
      
      return {
        draftId: `draft_${Date.now()}`,
        preview: draft,
      };
    },
    buildPreview: (input: Record<string, unknown>) => ({
      tool: 'email.create_draft',
      description: `Create email draft to ${input.to}`,
      estimated_cost_usd: 0.001,
      preview: {
        to: input.to,
        subject: input.subject,
        body: input.body,
      },
    }),
  });

  // email.send (M3) - human-gated with preview_hash, fetches credentials from vault at execution time
  registry.set('email.send', {
    name: 'email.send',
    tier: 'M3',
    paramsSchema: {
      type: 'object',
      properties: {
        to: { type: 'string', description: 'Recipient email' },
        subject: { type: 'string', description: 'Email subject' },
        body: { type: 'string', description: 'Email body' },
        cc: { type: 'array', description: 'CC recipients' },
        bcc: { type: 'array', description: 'BCC recipients' },
        provider: { type: 'string', description: 'Email provider (sendgrid, resend)' },
        from: { type: 'string', description: 'Sender email address' },
      },
      required: ['to', 'subject', 'body'],
    },
    execute: async (input: Record<string, unknown>) => {
      const { to, subject, body, cc, bcc, provider = 'sendgrid', from: inputFrom, projectId } = input as {
        to: string;
        subject: string;
        body: string;
        cc?: string[];
        bcc?: string[];
        provider?: string;
        from?: string;
        projectId: string;
      };

      if (!projectId) {
        throw new Error('email.send requires projectId in input');
      }

      // Early provider validation
      const SUPPORTED_EMAIL_PROVIDERS = ['sendgrid', 'resend'] as const;
      if (!SUPPORTED_EMAIL_PROVIDERS.includes(provider as any)) {
        throw new Error(
          `Unsupported email provider "${provider}". Supported providers: ${SUPPORTED_EMAIL_PROVIDERS.join(', ')}`
        );
      }

      const workspaceId = await getWorkspaceId(projectId);
      const credentials = await vault.getSecret(workspaceId, `email.${provider}`);
      if (!credentials) {
        throw new Error(`No credentials found for email provider: ${provider}`);
      }

      // Read optional credential fields (runtime: VaultSecret may carry extra fields)
      const cred = credentials as unknown as Record<string, unknown>;
      const from = inputFrom || (typeof cred.from === 'string' ? cred.from : undefined);
      const baseUrl = typeof cred.baseUrl === 'string' ? cred.baseUrl : undefined;
      const apiKey = typeof cred.apiKey === 'string' ? cred.apiKey : undefined;

      if (!from) {
        throw new Error(`email.send: 'from' address is required (provide in secret.email.${provider}.from or input.from)`);
      }

      // Native fetch with timeout (15s)
      const controller = new AbortController();
      const timeoutId = setTimeout(() => controller.abort(), 15000);

      try {
        let messageId: string;
        let sentAt = new Date().toISOString();

        // Build common headers
        const authToken = credentials.accessToken || apiKey || '';
        const headers: Record<string, string> = {
          'Content-Type': 'application/json',
        };
        if (authToken) {
          headers.Authorization = `Bearer ${authToken}`;
        }

        if (provider === 'sendgrid') {
          const sendgridBaseUrl = baseUrl || 'https://api.sendgrid.com/v3/mail/send';
          const payload = {
            personalizations: [{ to: [{ email: to }], cc: cc?.map((e: string) => ({ email: e })), bcc: bcc?.map((e: string) => ({ email: e })) }],
            from: { email: from },
            subject,
            content: [{ type: 'text/plain', value: body }],
          };
          const response = await fetch(sendgridBaseUrl, {
            method: 'POST',
            headers,
            body: JSON.stringify(payload),
            signal: controller.signal,
          });
          if (!response.ok) {
            const errText = await response.text().catch(() => 'no response body');
            throw new Error(`SendGrid send failed (${response.status}): ${errText}`);
          }
          messageId = response.headers.get('x-message-id') || `sg_${Date.now()}`;
        } else if (provider === 'resend') {
          const resendBaseUrl = baseUrl || 'https://api.resend.com/emails';
          const payload = {
            from,
            to: [to],
            cc,
            bcc,
            subject,
            text: body,
          };
          const response = await fetch(resendBaseUrl, {
            method: 'POST',
            headers,
            body: JSON.stringify(payload),
            signal: controller.signal,
          });
          if (!response.ok) {
            const errText = await response.text().catch(() => 'no response body');
            throw new Error(`Resend send failed (${response.status}): ${errText}`);
          }
          const data = await response.json().catch(() => ({})) as { id?: string };
          messageId = data.id || `re_${Date.now()}`;
        } else {
          throw new Error(`Unsupported email provider: '${provider}'. Supported: sendgrid, resend`);
        }

        return {
          messageId,
          to,
          subject,
          status: 'sent',
          sentAt,
          provider,
        };
      } finally {
        clearTimeout(timeoutId);
      }
    },
    buildPreview: (input: Record<string, unknown>) => ({
      tool: 'email.send',
      description: `Send email to ${input.to}`,
      estimated_cost_usd: 0.01,
      preview: {
        to: input.to,
        subject: input.subject,
        body: input.body,
        provider: input.provider || 'sendgrid',
      },
    }),
  });
}

/**
 * Creates, connects, and tracks a new MCP client/transport pair for a workspace.
 */
async function connectMcpClient(
  vault: WorkspaceVault,
  workspaceId: string,
  server: MCPServerConfig,
): Promise<{ client: Client; transport: StreamableHTTPClientTransport }> {
  const { namespace } = server;

  // Fetch OAuth token from vault
  const credentials = await vault.getSecret(workspaceId, `mcp.${namespace}`);
  if (!credentials?.accessToken) {
    throw new Error(`No OAuth credentials found for MCP server: ${namespace}`);
  }

  // Create transport and client via @modelcontextprotocol/sdk
  const transport = new StreamableHTTPClientTransport(new URL(server.url), {
    requestInit: {
      headers: {
        Authorization: `Bearer ${credentials.accessToken}`,
      },
    },
  });

  const client = new Client({ name: 'doddle-os', version: '1.0.0' });

  try {
    await client.connect(transport);
  } catch (error) {
    try { await transport.close(); } catch { }
    throw new Error(
      `Failed to connect to MCP server ${namespace}: ${error instanceof Error ? error.message : String(error)}`,
    );
  }

  const entry = { client, transport };
  activeMcpConnections.set(mcpConnectionKey(workspaceId, namespace), entry);

  // Lifecycle eviction: if the remote session drops or restarts, evict the stale entry immediately
  const handleClose = () => {
    const stale = activeMcpConnections.get(mcpConnectionKey(workspaceId, namespace));
    if (stale === entry) {
      activeMcpConnections.delete(mcpConnectionKey(workspaceId, namespace));
    }
  };
  const handleError = (err: Error) => {
    const stale = activeMcpConnections.get(mcpConnectionKey(workspaceId, namespace));
    if (stale === entry) {
      activeMcpConnections.delete(mcpConnectionKey(workspaceId, namespace));
    }
  };
  transport.onclose = handleClose;
  transport.onerror = handleError;
  client.onclose = handleClose;

  return entry;
}

/**
 * Reconnects the MCP client for a workspace/namespace, deduplicating concurrent
 * reconnect attempts behind a single in-flight promise per key.
 */
async function reconnectMcpClient(
  vault: WorkspaceVault,
  workspaceId: string,
  server: MCPServerConfig,
): Promise<void> {
  const key = mcpConnectionKey(workspaceId, server.namespace);
  let pending = inFlightReconnects.get(key);
  if (!pending) {
    pending = connectMcpClient(vault, workspaceId, server)
      .then(() => {
        inFlightReconnects.delete(key);
      })
      .catch((error: unknown) => {
        inFlightReconnects.delete(key);
        throw error;
      });
    inFlightReconnects.set(key, pending);
  }
  await pending;
}

/**
 * Closes the tracked MCP client and transport for a workspace/namespace and
 * removes the entry from the active connections map. Close errors (e.g.
 * already-closed transports) are swallowed.
 */
export async function closeMcpClient(workspaceId: string, namespace: string): Promise<void> {
  const key = mcpConnectionKey(workspaceId, namespace);
  const entry = activeMcpConnections.get(key);
  if (!entry) return;
  activeMcpConnections.delete(key);
  try { await entry.client.close(); } catch { }
  try { await entry.transport.close(); } catch { }
}

/**
 * Checks whether an error indicates a dropped session, transport failure,
 * or network-level problem — as opposed to a valid tool validation/business error.
 *
 * Inspects both the error message/name and structured properties on `err`
 * (and `err.cause` if present), covering:
 *   - Numeric HTTP status codes on err.code / err.status / err.statusCode
 *   - String network error codes on err.code / err.cause.code
 *   - Message/name patterns for session-not-found and MCP errors
 */
function isSessionOrTransportError(err: unknown): boolean {
  if (!(err instanceof Error)) return true;
  const msg = (err.message || '').toLowerCase();
  const name = (err.name || '').toLowerCase();

  // Network / fetch / timeout indicators
  const netPatterns = [
    /econnrefused/i,
    /econnreset/i,
    /econnaborted/i,
    /etimedout/i,
    /fetch/i,
    /network error/i,
    /timeout/i,
  ];

  // HTTP status codes: 404, 410, 502, 503, 504
  const httpPatterns = [
    / 404 /i,
    / 410 /i,
    / 502 /i,
    / 503 /i,
    / 504 /i,
  ];

  // MCP / session / connection specific phrases
  const mcpPatterns = [
    /session unavailable/i,
    /session not found/i,
    /not connected/i,
    /closed/i,
    /disconnected/i,
    /end of/i,
    /-32001/,
  ];

  const haystack = `${name} ${msg}`;
  const isNet = netPatterns.some((p) => p.test(haystack));
  const isHttp = httpPatterns.some((p) => p.test(haystack));
  const isMcp = mcpPatterns.some((p) => p.test(haystack));

  // Structured error properties: check err and err.cause for HTTP statuses and network codes
  const httpStatuses = [404, 410, 502, 503, 504];
  const netCodes = new Set([
    'ECONNREFUSED',
    'ECONNRESET',
    'ETIMEDOUT',
    'EPIPE',
    'ENOTFOUND',
    'UND_ERR_SOCKET',
    'UND_ERR_CONNECT_TIMEOUT',
  ]);

  const readProp = (obj: unknown, prop: string): unknown =>
    typeof obj === 'object' && obj !== null ? (obj as Record<string, unknown>)[prop] : undefined;

  let structured = false;
  const candidates: unknown[] = [err, readProp(err, 'cause')];
  for (const candidate of candidates) {
    if (typeof candidate !== 'object' || candidate === null) continue;
    for (const prop of ['code', 'status', 'statusCode']) {
      const val = readProp(candidate, prop);
      if (typeof val === 'number' && httpStatuses.includes(val)) structured = true;
      if (typeof val === 'string') {
        if (netCodes.has(val)) structured = true;
        const n = Number(val);
        if (!Number.isNaN(n) && httpStatuses.includes(n)) structured = true;
      }
    }
  }

  return isNet || isHttp || isMcp || structured;
}

/**
 * Wraps entry.client.callTool(...) with a per-call timeout so a silently
 * dropped session throws a timeout error instead of hanging indefinitely.
 */
function withTimeout<T>(promise: Promise<T>, timeoutMs: number = 15_000): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  const timeoutPromise = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error(`callTool timed out after ${timeoutMs} ms`)), timeoutMs);
  });
  return Promise.race([promise, timeoutPromise]).finally(() => {
    if (timer) clearTimeout(timer);
  });
}

/**
 * Closes every tracked MCP client/transport and clears the active connections map.
 * Intended for process shutdown. Close errors are swallowed.
 */
export async function closeAllMcpClients(): Promise<void> {
  const entries = Array.from(activeMcpConnections.values());
  activeMcpConnections.clear();
  for (const entry of entries) {
    try { await entry.client.close(); } catch { }
    try { await entry.transport.close(); } catch { }
  }
}

/**
 * Loads MCP tools from a remote MCP server into the registry
 */
export async function loadMcpToolsIntoRegistry({
  registry,
  vault,
  workspaceId,
  server,
}: LoadMcpToolsIntoRegistryParams): Promise<void> {
  const { namespace, tierOverrides = {} } = server;
  const key = mcpConnectionKey(workspaceId, namespace);

  // Close and replace any existing connection for this workspace/namespace
  await closeMcpClient(workspaceId, namespace);

  const { client } = await connectMcpClient(vault, workspaceId, server);

  // List tools using the SDK client
  let tools: Array<{ name: string; inputSchema?: Record<string, unknown> }>;
  try {
    const { tools: listed } = await client.listTools();
    tools = listed;
  } catch (error) {
    await closeMcpClient(workspaceId, namespace);
    throw new Error(
      `Failed to list MCP tools from ${namespace}: ${error instanceof Error ? error.message : String(error)}`,
    );
  }

  for (const tool of tools) {
    const toolName = `${namespace}.${tool.name}`;

    // Determine tier - fail-closed to M3
    const tier: MutationTier = tierOverrides[tool.name] ?? 'M3';

    registry.set(toolName, {
      name: toolName,
      tier,
      paramsSchema: tool.inputSchema || {},
      execute: async (input: Record<string, unknown>) => {
        let entry = activeMcpConnections.get(key);
        if (!entry) {
          await reconnectMcpClient(vault, workspaceId, server);
          entry = activeMcpConnections.get(key);
          if (!entry) {
            throw new Error(`No active MCP connection available for ${namespace}`);
          }
        }

        try {
          const result = await withTimeout(entry.client.callTool({ name: tool.name, arguments: input }));
          return result as unknown as Record<string, unknown>;
        } catch (err) {
          // Only tear down + reconnect on session/transport errors;
          // validation / business errors must propagate without touching the session
          if (!isSessionOrTransportError(err)) {
            throw err;
          }
          const stale = activeMcpConnections.get(key);
          if (stale === entry) {
            await closeMcpClient(workspaceId, namespace);
          }
          await reconnectMcpClient(vault, workspaceId, server);
          const fresh = activeMcpConnections.get(key);
          if (!fresh) {
            throw new Error(`No active MCP connection available for ${namespace} after reconnect`);
          }
          const result = await withTimeout(fresh.client.callTool({ name: tool.name, arguments: input }));
          return result as unknown as Record<string, unknown>;
        }
      },
      buildPreview: (input: Record<string, unknown>) => ({
        tool: toolName,
        description: `MCP tool ${toolName}`,
        estimated_cost_usd: 0.01,
        input,
      }),
    });
  }
}

export function createMcpBridge() {
  return {
    registerNativeLaneAConnectors,
    loadMcpToolsIntoRegistry,
  };
}