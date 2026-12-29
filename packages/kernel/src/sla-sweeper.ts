import { Pool, PoolClient } from 'pg';
import type { Redis as RedisClient } from 'ioredis';
import type { ApprovalStatus, ToolExecStatus, RunStatus } from '@doddle/contracts';
import { publishProjectEvent } from './events.js';

export interface SLAConfig {
  warningThresholdPct?: number; // default 75
  intervalMs?: number; // default 30000
}

export interface SweepResult {
  warned: number;
  expired: number;
  errors: string[];
}

export async function sweepExpiredApprovals(
  pgPool: Pool,
  redis?: RedisClient,
  config: SLAConfig = {}
): Promise<SweepResult> {
  const { warningThresholdPct = 75, intervalMs = 30000 } = config;
  const result: SweepResult = { warned: 0, expired: 0, errors: [] };
  const client = await pgPool.connect();

  try {
    // 1. 75% TTL Warning (fire once)
    const warnedResult = await client.query(`
      WITH to_warn AS (
        SELECT a.id, r.project_id, a.run_id, a.tool_execution_id,
               a.created_at, a.sla_expires_at,
               (a.sla_expires_at - a.created_at) * ($1 / 100.0) AS warn_after
        FROM approvals a
        JOIN runs r ON r.id = a.run_id
        WHERE a.status = 'pending'
          AND a.sla_expires_at IS NOT NULL
          AND a.sla_warned_at IS NULL
          AND now() - a.created_at >= (a.sla_expires_at - a.created_at) * ($1 / 100.0)
      )
      UPDATE approvals a
      SET sla_warned_at = now(), updated_at = now()
      FROM to_warn tw
      WHERE a.id = tw.id
      RETURNING a.id, tw.project_id as project_id, a.run_id, a.tool_execution_id;
    `, [75]);

    for (const row of warnedResult.rows) {
      result.warned++;
      const message = `SLA 75% warning for approval ${row.id} (run ${row.run_id})`;
      console.warn(`[SLA Sweeper] ${message}`);
      
      if (redis) {
        await publishProjectEvent(pgPool, redis, row.project_id, 'approval_sla_warning', {
          approval_id: row.id,
          run_id: row.run_id,
          tool_execution_id: row.tool_execution_id,
          threshold_pct: 75,
        });
      }
    }

    // 2. 100% TTL Auto-Reject (hard fail-closed)
    const expiredResult = await client.query(`
      WITH to_expire AS (
        SELECT a.id, r.project_id, a.run_id, a.tool_execution_id, a.kind
        FROM approvals a
        JOIN runs r ON r.id = a.run_id
        WHERE a.status = 'pending'
          AND a.sla_expires_at IS NOT NULL
          AND a.sla_expires_at <= now()
        FOR UPDATE SKIP LOCKED
      )
      UPDATE approvals a
      SET status = 'rejected'::approval_status,
          decided_at = now(),
          decision_reason = 'SLA expired — auto-rejected',
          updated_at = now()
      FROM to_expire te
      WHERE a.id = te.id
      RETURNING a.id, te.project_id as project_id, a.run_id, a.tool_execution_id, a.kind;
    `);

    for (const row of expiredResult.rows) {
      result.expired++;
      const message = `SLA expired — auto-rejected approval ${row.id} (run ${row.run_id}, kind ${row.kind})`;
      console.warn(`[SLA Sweeper] ${message}`);

      // Reject linked tool_execution if present
      if (row.tool_execution_id) {
        await pgPool.query(
          `UPDATE tool_executions 
           SET status = 'failed', 
               error = 'SLA expired — approval auto-rejected', 
               completed_at = now() 
           WHERE id = $1`,
          [row.tool_execution_id]
        );
      }

      // Fail the run
      await pgPool.query(
        `UPDATE runs 
         SET status = 'failed'::run_status, 
             error = 'Approval SLA expired — auto-rejected', 
             completed_at = now(), 
             updated_at = now() 
         WHERE id = $1`,
        [row.run_id]
      );

      // Publish event
      if (redis) {
        await publishProjectEvent(pgPool, redis, row.project_id, 'approval_sla_expired', {
          approval_id: row.id,
          run_id: row.run_id,
          tool_execution_id: row.tool_execution_id,
          kind: row.kind,
        });
      }
    }

    await client.query('COMMIT');
  } catch (error) {
    await client.query('ROLLBACK');
    result.errors.push(error instanceof Error ? error.message : String(error));
    console.error('[SLA Sweeper] Error:', error);
  } finally {
    client.release();
  }

  return result;
}

export function createSLASweeper(pgPool: Pool, redis?: RedisClient, config: SLAConfig = {}) {
  const { intervalMs = 30000 } = config;
  let intervalId: NodeJS.Timeout | null = null;

  return {
    start() {
      if (intervalId) return;
      intervalId = setInterval(async () => {
        try {
          const result = await sweepExpiredApprovals(pgPool, redis, config);
          if (result.warned > 0 || result.expired > 0) {
            console.log(`[SLA Sweeper] Sweep complete: warned=${result.warned}, expired=${result.expired}, errors=${result.errors.length}`);
          }
          if (result.errors.length > 0) {
            console.error('[SLA Sweeper] Errors:', result.errors);
          }
        } catch (error) {
          console.error('[SLA Sweeper] Unexpected error:', error);
        }
      }, config.intervalMs || 30000);
    },

    stop() {
      if (intervalId) {
        clearInterval(intervalId);
        intervalId = null;
      }
    },

    async sweepOnce() {
      return sweepExpiredApprovals(pgPool, redis, config);
    },
  };
}