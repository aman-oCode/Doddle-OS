import { Pool } from 'pg';
import type { FastifyRequest, FastifyReply } from 'fastify';
import { createHmac, timingSafeEqual, scryptSync, randomBytes } from 'node:crypto';

export interface AuthUser {
  userId: string;
  orgId: string;
  role: string;
  email: string;
}

export interface AuthContext {
  user: AuthUser;
}

declare module 'fastify' {
  interface FastifyRequest {
    auth?: AuthContext;
  }
}

const DEV_JWT_SECRET = 'dev-only-jwt-secret';

function getJwtSecret(): string | undefined {
  if (process.env.NODE_ENV !== 'production') {
    return process.env.JWT_SECRET || DEV_JWT_SECRET;
  }
  return process.env.JWT_SECRET;
}

export function assertProductionAuthReady(): void {
  if (process.env.NODE_ENV === 'production') {
    const secret = process.env.JWT_SECRET;
    if (!secret) throw new Error('JWT_SECRET is required in production');
    if (secret.length < 32) throw new Error('JWT_SECRET must be at least 32 characters');
    const weakDefaults = ['dev-secret-change-in-production-min-32-chars', 'changeme', 'secret'];
    if (weakDefaults.includes(secret)) throw new Error('JWT_SECRET must not be a known weak default');
  }
}

export function isDevAuthEnabled(): boolean {
  return process.env.NODE_ENV !== 'production' && process.env.DEV_AUTH === '1';
}

function base64url(input: string): string {
  return Buffer.from(input).toString('base64url');
}

export function createToken(payload: { userId: string; orgId: string; role?: string; email?: string }, expiresInSeconds: number = 3600): string {
  const now = Math.floor(Date.now() / 1000);
  const tokenPayload = {
    userId: payload.userId,
    orgId: payload.orgId,
    role: payload.role,
    email: payload.email,
    exp: now + expiresInSeconds,
    iat: now,
  };
  const header = { alg: 'HS256', typ: 'JWT' };
  const headerSeg = base64url(JSON.stringify(header));
  const payloadSeg = base64url(JSON.stringify(tokenPayload));
  const signingInput = `${headerSeg}.${payloadSeg}`;
  const secret = getJwtSecret();
  if (!secret) throw new Error('JWT_SECRET is required');
  const signature = createHmac('sha256', secret).update(signingInput).digest('base64url');
  return `${signingInput}.${signature}`;
}

export function createRefreshToken(payload: { userId: string; orgId: string; role?: string; email?: string }, expiresInSeconds: number = 7 * 24 * 3600): string {
  const now = Math.floor(Date.now() / 1000);
  const tokenPayload = {
    userId: payload.userId,
    orgId: payload.orgId,
    role: payload.role,
    email: payload.email,
    type: 'refresh',
    exp: now + expiresInSeconds,
    iat: now,
  };
  const header = { alg: 'HS256', typ: 'JWT' };
  const headerSeg = base64url(JSON.stringify(header));
  const payloadSeg = base64url(JSON.stringify(tokenPayload));
  const signingInput = `${headerSeg}.${payloadSeg}`;
  const secret = getJwtSecret();
  if (!secret) throw new Error('JWT_SECRET is required');
  const signature = createHmac('sha256', secret).update(signingInput).digest('base64url');
  return `${signingInput}.${signature}`;
}

function verifySignedToken(token: string): Record<string, unknown> | null {
  try {
    const parts = token.split('.');
    if (parts.length !== 3) return null;
    const [headerSeg, payloadSeg, signatureSeg] = parts;
    const header = JSON.parse(Buffer.from(headerSeg, 'base64url').toString('utf-8'));
    if (header.alg !== 'HS256') return null;
    const secret = getJwtSecret();
    if (!secret) return null;
    const expectedSignature = createHmac('sha256', secret).update(`${headerSeg}.${payloadSeg}`).digest('base64url');
    const sigBuf = Buffer.from(signatureSeg);
    const expectedBuf = Buffer.from(expectedSignature);
    if (sigBuf.length !== expectedBuf.length || !timingSafeEqual(sigBuf, expectedBuf)) return null;
    const payload = JSON.parse(Buffer.from(payloadSeg, 'base64url').toString('utf-8'));
    if (typeof payload.exp !== 'number' || payload.exp * 1000 <= Date.now()) return null;
    return payload as Record<string, unknown>;
  } catch {
    return null;
  }
}

export function verifyToken(token: string): (AuthUser & { iat?: number; exp?: number }) | null {
  const payload = verifySignedToken(token);
  if (!payload) return null;
  if (payload.type === 'refresh') return null;
  return payload as unknown as AuthUser & { iat?: number; exp?: number };
}

export function verifyRefreshToken(token: string): (AuthUser & { iat?: number; exp?: number; type?: string }) | null {
  const payload = verifySignedToken(token);
  if (!payload) return null;
  if (payload.type !== 'refresh') return null;
  return payload as unknown as AuthUser & { iat?: number; exp?: number; type?: string };
}

export function hashPassword(password: string): string {
  const salt = randomBytes(16).toString('hex');
  const derivedKey = scryptSync(password, salt, 64).toString('hex');
  return `${salt}:${derivedKey}`;
}

export function verifyPassword(password: string, storedHash: string): boolean {
  try {
    const parts = storedHash.split(':');
    if (parts.length !== 2) return false;
    const [salt, keyHex] = parts;
    if (!salt || !keyHex) return false;
    const expectedBuf = Buffer.from(keyHex, 'hex');
    if (expectedBuf.length === 0) return false;
    const derivedBuf = scryptSync(password, salt, expectedBuf.length);
    if (derivedBuf.length !== expectedBuf.length) return false;
    return timingSafeEqual(derivedBuf, expectedBuf);
  } catch {
    return false;
  }
}

export function extractBearerToken(authHeader?: string): string | null {
  if (!authHeader) return null;
  const parts = authHeader.split(' ');
  if (parts.length === 2 && parts[0].toLowerCase() === 'bearer') return parts[1];
  return null;
}

export function createAuthMiddleware() {
  return async function authMiddleware(request: FastifyRequest, reply: FastifyReply): Promise<void> {
    const authHeader = request.headers.authorization;
    const token = extractBearerToken(authHeader);
    if (!token) {
      reply.code(401);
      return reply.send({ error: 'Unauthorized' });
    }
    const decoded = verifyToken(token);
    if (!decoded) {
      reply.code(401);
      return reply.send({ error: 'Unauthorized' });
    }
    request.auth = { user: decoded as AuthUser };
  };
}

export function requireAuth(pgPool: Pool) {
  return async function requireAuthHook(request: FastifyRequest, reply: FastifyReply): Promise<void> {
    const devUserId = request.headers['x-dev-user-id'];
    if (isDevAuthEnabled() && devUserId) {
      const client = await pgPool.connect();
      try {
        const res = await client.query(`SELECT id AS "userId", org_id, role, email FROM users WHERE id = $1`, [devUserId]);
        if (res.rows.length > 0) {
          const row = res.rows[0];
          request.auth = {
            user: {
              userId: row.userId,
              orgId: row.org_id,
              role: row.role,
              email: row.email,
            },
          };
          return;
        }
      } finally {
        client.release();
      }
    }

    const authHeader = request.headers.authorization;
    const token = extractBearerToken(authHeader);
    if (!token) {
      reply.code(401);
      return reply.send({ error: 'Unauthorized' });
    }
    const decoded = verifyToken(token);
    if (!decoded) {
      reply.code(401);
      return reply.send({ error: 'Unauthorized' });
    }
    const client = await pgPool.connect();
    try {
      const res = await client.query(`SELECT id AS "userId", org_id, role, email FROM users WHERE id = $1`, [decoded.userId]);
      if (res.rows.length === 0) {
        reply.code(401);
        return reply.send({ error: 'Unauthorized' });
      }
      const row = res.rows[0];
      request.auth = {
        user: {
          userId: row.userId,
          orgId: row.org_id,
          role: row.role,
          email: row.email,
        },
      };
    } finally {
      client.release();
    }
  };
}

export function requireWorkspaceRole(allowedRoles: string[]) {
  return function requireWorkspaceRoleFactory(pgPool: Pool) {
    return async function requireWorkspaceRoleHook(request: FastifyRequest, reply: FastifyReply): Promise<void> {
      const wsId = (request.params as Record<string, string>).wsId;
      if (!wsId || !request.auth) {
        reply.code(403);
        return reply.send({ error: 'Insufficient role' });
      }
      const userId = request.auth.user.userId;
      const client = await pgPool.connect();
      try {
        const res = await client.query(
          `SELECT role FROM workspace_members WHERE workspace_id = $1 AND user_id = $2`,
          [wsId, userId]
        );
        if (res.rows.length === 0 || !allowedRoles.includes(res.rows[0].role)) {
          reply.code(403);
          return reply.send({ error: 'Insufficient role' });
        }
      } finally {
        client.release();
      }
    };
  };
}