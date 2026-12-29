import { Pool } from 'pg';
import { createHash } from 'crypto';
import { publishProjectEvent } from './events.js';
import type { ApprovalDto, ApprovalStatus, ToolExecStatus } from '@doddle/contracts';
import type { Redis as RedisClient } from 'ioredis';

export interface ApprovalDecisionInput {
  approvalId: string;
  userId: string;
  workspaceId: string;
  decision: 'approve' | 'reject';
  reason?: string;
  submittedPreviewJson: Record<string, unknown>;
}

export type ApprovalDecisionResult = 
  | { ok: 1; approval: ApprovalDto; runStatus: string }
  | { ok: 0; error: string; status?: number };

export class Approvals {
  private pgPool: Pool;
  private redis: RedisClient;

  constructor(pgPool: Pool, redis: RedisClient) {
    this.pgPool = pgPool;
    this.redis = redis;
  }

  async decideApproval(input: ApprovalDecisionInput): Promise<ApprovalDecisionResult> {
    const client = await this.pgPool.connect();
    
    try {
      await client.query('BEGIN');

      // Lock the approval for update
      const approvalLock = await client.query(
        `SELECT a.*, r.project_id, r.id as run_id, r.status as run_status, te.id as te_id, te.tool_name, te.tier
         FROM approvals a
         JOIN runs r ON r.id = a.run_id
         JOIN tool_executions te ON te.id = a.tool_execution_id
         WHERE a.id = $1 FOR UPDATE`,
        [input.approvalId]
      );

      if (approvalLock.rows.length === 0) {
        await client.query('ROLLBACK');
        return { ok: 0, error: 'Approval not found', status: 404 };
      }

      const approval = approvalLock.rows[0] as ApprovalDto & { project_id: string; run_id: string; run_status: string; te_id: string; tool_name: string; tier: string };

      // Check status is pending
      if (approval.status !== 'pending') {
        await client.query('ROLLBACK');
        return { ok: 0, error: `Approval already ${approval.status}`, status: 409 };
      }

      // Check SLA expiry
      if (approval.sla_expires_at && new Date(approval.sla_expires_at) < new Date()) {
        await client.query(
          `UPDATE approvals SET status = 'expired', decided_at = now(), updated_at = now() WHERE id = $1`,
          [input.approvalId]
        );
        await client.query('COMMIT');
        return { ok: 0, error: 'Approval expired', status: 410 };
      }

      // Verify workspace membership and RBAC
      const membershipCheck = await client.query(
        `SELECT role FROM workspace_members WHERE workspace_id = $1 AND user_id = $2`,
        [input.workspaceId, input.userId]
      );

      if (membershipCheck.rows.length === 0) {
        await client.query('ROLLBACK');
        return { ok: 0, error: 'User not a member of workspace', status: 403 };
      }

      const role = membershipCheck.rows[0].role;
      const allowedRoles = ['owner', 'admin', 'approver'];
      if (!allowedRoles.includes(role)) {
        await client.query('ROLLBACK');
        return { ok: 0, error: 'Insufficient permissions to approve', status: 403 };
      }

      // Verify preview_hash matches exactly (SHA-256 of canonical JSON)
      const submittedHash = this.computePreviewHash(input.submittedPreviewJson);
      if (submittedHash !== approval.preview_hash) {
        await client.query('ROLLBACK');
        return { ok: 0, error: 'Preview hash mismatch - payload tampered', status: 409 };
      }

      const newApprovalStatus: ApprovalStatus = input.decision === 'approve' ? 'approved' : 'rejected';
      const newToolExecStatus: ToolExecStatus = input.decision === 'approve' ? 'approved_ready' : 'failed';
      const newRunStatus = 'parked_approval';

      // Update approval
      await client.query(
        `UPDATE approvals 
         SET status = $1, decided_by = $2, decided_at = now(), decision_reason = $3, updated_at = now()
         WHERE id = $4`,
        [newApprovalStatus, input.userId, input.reason || null, input.approvalId]
      );

      // Update tool_execution
      if (input.decision === 'approve') {
        await client.query(
          `UPDATE tool_executions SET status = 'approved_ready' WHERE id = $1`,
          [approval.te_id]
        );
      } else {
        await client.query(
          `UPDATE tool_executions SET status = 'failed', error = $1, completed_at = now() WHERE id = $2`,
          [input.reason || 'Approval rejected', approval.te_id]
        );
      }

      // Update run status (will be picked up by worker on next poll)
      await client.query(
        `UPDATE runs SET status = $1, updated_at = now() WHERE id = $2`,
        [newRunStatus, approval.run_id]
      );

      // Publish project event via Redis Pub/Sub
      await publishProjectEvent(this.pgPool, this.redis, approval.project_id, 'approval_decided', {
        approval_id: input.approvalId,
        decision: input.decision,
        decided_by: input.userId
      });

      await client.query('COMMIT');

      // Return updated approval
      const updatedApproval = await client.query(
        `SELECT * FROM approvals WHERE id = $1`,
        [input.approvalId]
      );

      return {
        ok: 1,
        approval: updatedApproval.rows[0] as ApprovalDto,
        runStatus: newRunStatus
      };
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    } finally {
      client.release();
    }
  }

  private computePreviewHash(previewJson: Record<string, unknown>): string {
    const canonical = this.canonicalJson(previewJson);
    return createHash('sha256').update(canonical).digest('hex');
  }

  private canonicalJson(obj: unknown): string {
    if (obj === null) return 'null';
    if (typeof obj !== 'object') return JSON.stringify(obj);
    if (Array.isArray(obj)) {
      return '[' + obj.map(item => this.canonicalJson(item)).join(',') + ']';
    }
    const keys = Object.keys(obj as Record<string, unknown>).sort();
    return '{' + keys.map(k => JSON.stringify(k) + ':' + this.canonicalJson((obj as Record<string, unknown>)[k])).join(',') + '}';
  }
}

export function createApprovals(pgPool: Pool, redis: RedisClient): Approvals {
  return new Approvals(pgPool, redis);
}