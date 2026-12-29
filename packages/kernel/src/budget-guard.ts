import { Redis } from 'ioredis';
import type { Redis as RedisClient } from 'ioredis';
import { Pool } from 'pg';
import { readFileSync } from 'fs';
import { fileURLToPath } from 'url';
import { dirname, join } from 'path';

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);

export interface BudgetConfig {
  redisUrl: string;
  pgPool: Pool;
}

export type ReservationResult = 
  | { ok: 1; reserved: string; new_reserved: string }
  | { ok: 0; error: string; available?: number; requested?: number }
  | { ok: -1; error: 'cache_miss' };

export type SettleResult = 
  | { ok: 1; settled: string; released: string; new_settled: string; new_reserved: string }
  | { ok: 0; error: string; settled?: string; cap?: string }
  | { ok: -1; error: 'cache_miss' };

export interface BudgetState {
  cap: string;
  settled: string;
  reserved: string;
  available: string;
}

export class BudgetGuard {
  private redis: RedisClient;
  private pgPool: Pool;
  private reserveScriptSha: string;
  private settleScriptSha: string;
  private cleanupScriptSha: string;

  constructor(config: BudgetConfig) {
    this.redis = new Redis(config.redisUrl) as RedisClient;
    this.pgPool = config.pgPool;
    this.reserveScriptSha = '';
    this.settleScriptSha = '';
    this.cleanupScriptSha = '';
  }

  async connect(): Promise<void> {
    // Load scripts and get SHAs
    const reserveScript = readFileSync(join(__dirname, '../lua/budget_reserve.lua'), 'utf-8');
    const settleScript = readFileSync(join(__dirname, '../lua/budget_settle.lua'), 'utf-8');
    const cleanupScript = readFileSync(join(__dirname, '../lua/budget_cleanup.lua'), 'utf-8');
    
    this.reserveScriptSha = (await this.redis.script('LOAD', reserveScript)) as string;
    this.settleScriptSha = (await this.redis.script('LOAD', settleScript)) as string;
    this.cleanupScriptSha = (await this.redis.script('LOAD', cleanupScript)) as string;
  }

  async disconnect(): Promise<void> {
    await this.redis.quit();
  }

  async hydrateFromPostgres(projectId: string): Promise<BudgetState> {
    const client = await this.pgPool.connect();
    try {
      const result = await client.query(
        `SELECT 
           COALESCE(config->>'budget_cap_usd', '100') as cap,
           COALESCE((
             SELECT SUM(cost_usd)::text 
             FROM usage_ledger 
             WHERE project_id = $1
           ), '0') as settled
         FROM projects WHERE id = $1`,
        [projectId]
      );

      if (result.rows.length === 0) {
        throw new Error(`Project ${projectId} not found`);
      }

      const { cap, settled } = result.rows[0];
      const reserved = '0';

      await this.redis.set(`budget:cap:${projectId}`, cap);
      await this.redis.set(`budget:settled:${projectId}`, settled);
      await this.redis.set(`budget:reserved:${projectId}`, reserved);
      await this.redis.del(`budget:reservations:${projectId}`);

      return {
        cap,
        settled,
        reserved,
        available: (parseFloat(cap) - parseFloat(settled) - parseFloat(reserved)).toString()
      };
    } finally {
      client.release();
    }
  }

  async ensureHydrated(projectId: string): Promise<void> {
    const cap = await this.redis.get(`budget:cap:${projectId}`);
    if (!cap) {
      await this.hydrateFromPostgres(projectId);
    }
  }

  async reserve(
    projectId: string,
    amount: number,
    reservationId: string,
    ttlSeconds: number = 300,
    workerId: string
  ): Promise<ReservationResult> {
    await this.ensureHydrated(projectId);

    const result = await this.redis.evalsha(
      this.reserveScriptSha,
      1,
      projectId,
      amount.toString(),
      reservationId,
      ttlSeconds.toString(),
      workerId
    ) as string;

    return JSON.parse(result);
  }

  async settle(
    projectId: string,
    actualAmount: number,
    reservationId: string
  ): Promise<SettleResult> {
    await this.ensureHydrated(projectId);

    const result = await this.redis.evalsha(
      this.settleScriptSha,
      1,
      projectId,
      actualAmount.toString(),
      reservationId
    ) as string;

    return JSON.parse(result);
  }

  async cleanup(projectId: string): Promise<{ ok: 1; cleaned: number; released: string }> {
    const result = await this.redis.evalsha(
      this.cleanupScriptSha,
      1,
      projectId
    ) as string;

    return JSON.parse(result);
  }

  async getState(projectId: string): Promise<BudgetState> {
    await this.ensureHydrated(projectId);

    const [cap, settled, reserved] = await Promise.all([
      this.redis.get(`budget:cap:${projectId}`),
      this.redis.get(`budget:settled:${projectId}`),
      this.redis.get(`budget:reserved:${projectId}`)
    ]);

    const capNum = parseFloat(cap || '0');
    const settledNum = parseFloat(settled || '0');
    const reservedNum = parseFloat(reserved || '0');

    return {
      cap: cap || '0',
      settled: settled || '0',
      reserved: reserved || '0',
      available: (capNum - settledNum - reservedNum).toString()
    };
  }

  getRedisClient(): RedisClient {
    return this.redis;
  }
}

export function createBudgetGuard(config: BudgetConfig): BudgetGuard {
  return new BudgetGuard(config);
}