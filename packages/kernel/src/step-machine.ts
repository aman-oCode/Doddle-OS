import { Pool, PoolClient } from 'pg';
import { createHash } from 'crypto';
import { BudgetGuard } from './budget-guard.js';
import { LLMGateway } from './llm-gateway.js';
import { publishProjectEvent } from './events.js';
import type { ToolExecutionDto, RunDto, ApprovalDto, MutationTier, ToolExecStatus, RunStatus, ApprovalStatus, TaskDto } from '@doddle/contracts';
import type { Redis as RedisClient } from 'ioredis';

export interface ToolDefinition {
  name: string;
  tier: MutationTier;
  execute: (input: Record<string, unknown>) => Promise<Record<string, unknown>>;
  buildPreview: (input: Record<string, unknown>) => Record<string, unknown>;
  paramsSchema?: {
    type?: string;
    properties?: Record<string, { type: string; description?: string }>;
    required?: string[];
  };
}

export interface BlueprintTask {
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

export interface BlueprintManifest {
  vertical_slug: string;
  name: string;
  version: string;
  description: string;
  roles: Array<{ key: string; name: string; description: string; tools: string[] }>;
  tasks: BlueprintTask[];
  task_dependencies: Array<{ task_key: string; depends_on_task_key: string; gate: string }>;
  default_config: Record<string, unknown>;
}

export interface StepMachineConfig {
  pgPool: Pool;
  budgetGuard: BudgetGuard;
  tools: Map<string, ToolDefinition>;
  workerId: string;
  requesterId: string;
  llmGateway?: LLMGateway;
  blueprintManifest?: BlueprintManifest;
  redis: RedisClient;
}

export interface StepExecutionResult {
  run: RunDto;
  toolExecution: ToolExecutionDto | null;
  approval: ApprovalDto | null;
  shouldContinue: boolean;
  error?: string;
}

export class StepMachine {
  private pgPool: Pool;
  private budgetGuard: BudgetGuard;
  private tools: Map<string, ToolDefinition>;
  private workerId: string;
  private requesterId: string;
  private llmGateway?: LLMGateway;
  private blueprintManifest?: BlueprintManifest;
  private redis: RedisClient;
  private taskOutputs: Map<string, unknown> = new Map();
  private conversationHistory: Array<{ role: 'user' | 'model' | 'system'; parts: Array<{ text: string } | { functionCall: { name: string; args: Record<string, unknown> } } | { functionResponse: { name: string; response: Record<string, unknown> } }> }> = [];

  constructor(config: StepMachineConfig) {
    this.pgPool = config.pgPool;
    this.budgetGuard = config.budgetGuard;
    this.tools = config.tools;
    this.workerId = config.workerId;
    this.requesterId = config.requesterId;
    this.llmGateway = config.llmGateway;
    this.blueprintManifest = config.blueprintManifest;
    this.redis = config.redis;
  }

  async executeStep(run: RunDto): Promise<StepExecutionResult> {
    const client = await this.pgPool.connect();
    
    try {
      await client.query('BEGIN');

      // Lock the run for update
      const runLock = await client.query(
        `SELECT * FROM runs WHERE id = $1 FOR UPDATE`,
        [run.id]
      );

      if (runLock.rows.length === 0) {
        throw new Error(`Run ${run.id} not found`);
      }

      const currentRun = runLock.rows[0] as RunDto;
      
      if (currentRun.status === 'parked_approval' || currentRun.status === 'paused_approval') {
        // Check if there's a pending approval that was resolved
        const approvalCheck = await client.query(
          `SELECT a.*, te.id as te_id 
           FROM approvals a
           JOIN tool_executions te ON te.id = a.tool_execution_id
           WHERE a.run_id = $1 AND a.status IN ('approved', 'rejected')
           ORDER BY a.created_at DESC LIMIT 1`,
          [run.id]
        );

        if (approvalCheck.rows.length > 0) {
          const approval = approvalCheck.rows[0] as ApprovalDto & { te_id: string };
          const teResult = await client.query(
            `SELECT * FROM tool_executions WHERE id = $1`,
            [approval.te_id]
          );
          const toolExec = teResult.rows[0] as ToolExecutionDto;

          if (approval.status === 'approved') {
            // Execute the M3 tool now
            const tool = this.tools.get(toolExec.tool_name);
            if (!tool) {
              throw new Error(`Tool ${toolExec.tool_name} not registered`);
            }

            let output;
            try {
              output = await tool.execute(toolExec.input as Record<string, unknown>);
            } catch (error) {
              // Mark task as failed on execution error
              await client.query(
                `UPDATE tasks SET status = 'failed', completed_at = now(), updated_at = now() WHERE id = (
                  SELECT id FROM tasks WHERE pipeline_id = (SELECT pipeline_id FROM runs WHERE id = $1) AND status = 'running'
                )`,
                [run.id]
              );

              // Publish task completed event for SSE clients
              await publishProjectEvent(this.pgPool, this.redis, run.project_id, 'task_completed', {
                tool_name: toolExec.tool_name,
                error: error instanceof Error ? error.message : 'Unknown error'
              });

              // Still advance to next task even on execution failure
              const nextTask = await this.getNextPendingTask(client, currentRun);
              if (nextTask) {
                await client.query(
                  `UPDATE runs SET status = 'queued', current_step = current_step + 1, worker_id = NULL, lease_expires_at = NULL, updated_at = now() WHERE id = $1`,
                  [run.id]
                );
              } else {
                await client.query(
                  `UPDATE runs SET status = 'completed', completed_at = now(), updated_at = now() WHERE id = $1`,
                  [run.id]
                );
              }
              await client.query('COMMIT');
              return { 
                run: { ...currentRun, status: nextTask ? 'queued' : 'completed', current_step: currentRun.current_step + 1, worker_id: null, lease_expires_at: null }, 
                toolExecution: { ...toolExec, status: 'failed', error: error instanceof Error ? error.message : 'Unknown error' }, 
                approval: null, 
                shouldContinue: !!nextTask 
              };
            }
            
            // Mark the corresponding task as completed
            await client.query(
              `UPDATE tasks SET status = 'completed', completed_at = now(), updated_at = now() WHERE id = (
                SELECT id FROM tasks WHERE pipeline_id = (SELECT pipeline_id FROM runs WHERE id = $1) AND status = 'running'
              )`,
              [run.id]
            );
            
            // Advance to next task in DAG
            const nextTask = await this.getNextPendingTask(client, currentRun);
            if (nextTask) {
              await client.query(
                `UPDATE runs SET status = 'queued', current_step = current_step + 1, worker_id = NULL, lease_expires_at = NULL, updated_at = now() WHERE id = $1`,
                [run.id]
              );
            } else {
              // No more tasks - complete the run
              await client.query(
                `UPDATE runs SET status = 'completed', completed_at = now(), updated_at = now() WHERE id = $1`,
                [run.id]
              );
            }

            // Publish task completed event for SSE clients
            await publishProjectEvent(this.pgPool, this.redis, run.project_id, 'task_completed', {
              tool_name: toolExec.tool_name,
              output
            });
            
            await client.query('COMMIT');
            return { 
              run: { ...currentRun, status: nextTask ? 'queued' : 'completed', current_step: currentRun.current_step + 1, worker_id: null, lease_expires_at: null }, 
              toolExecution: { ...toolExec, status: 'completed', output }, 
              approval: null, 
              shouldContinue: !!nextTask 
            };
          } else {
            // Rejected - record rejection and advance step
            await client.query(
              `UPDATE tool_executions SET status = 'failed', error = $1, completed_at = now() WHERE id = $2`,
              [approval.decision_reason || 'Approval rejected', approval.te_id]
            );

            // Mark the corresponding task as failed
            await client.query(
              `UPDATE tasks SET status = 'failed', completed_at = now(), updated_at = now() WHERE id = (
                SELECT id FROM tasks WHERE pipeline_id = (SELECT pipeline_id FROM runs WHERE id = $1) AND status = 'running'
              )`,
              [run.id]
            );

            // Publish task completed event for SSE clients
            await publishProjectEvent(this.pgPool, this.redis, run.project_id, 'task_completed', {
              tool_name: toolExec.tool_name,
              error: approval.decision_reason || 'Approval rejected'
            });

            // Still advance to next task even on rejection
            const nextTask = await this.getNextPendingTask(client, currentRun);
            if (nextTask) {
              await client.query(
                `UPDATE runs SET status = 'queued', current_step = current_step + 1, worker_id = NULL, lease_expires_at = NULL, updated_at = now() WHERE id = $1`,
                [run.id]
              );
            } else {
              await client.query(
                `UPDATE runs SET status = 'completed', completed_at = now(), updated_at = now() WHERE id = $1`,
                [run.id]
              );
            }

            await client.query('COMMIT');
            return { 
              run: { ...currentRun, status: nextTask ? 'queued' : 'completed', current_step: currentRun.current_step + 1, worker_id: null, lease_expires_at: null }, 
              toolExecution: { ...toolExec, status: 'failed', error: approval.decision_reason || 'Approval rejected' }, 
              approval: null, 
              shouldContinue: !!nextTask 
            };
          }
        }
      }

      // Check if run is already completed (safety net for step count)
      if (currentRun.current_step >= currentRun.total_steps) {
        await client.query(
          `UPDATE runs SET status = 'completed', completed_at = now(), updated_at = now() WHERE id = $1`,
          [run.id]
        );
        await client.query('COMMIT');
        return { run: { ...currentRun, status: 'completed' }, toolExecution: null, approval: null, shouldContinue: false };
      }

      // Check if run is already completed (by task completion)
      const pendingTask = await this.getNextPendingTask(client, currentRun);
      if (!pendingTask) {
        // No more tasks - check if we're at the end
        const taskCountResult = await client.query(
          `SELECT COUNT(*) as count FROM tasks WHERE pipeline_id = (SELECT pipeline_id FROM runs WHERE id = $1)`,
          [run.id]
        );
        const completedCountResult = await client.query(
          `SELECT COUNT(*) as count FROM tasks 
           WHERE pipeline_id = (SELECT pipeline_id FROM runs WHERE id = $1) AND status = 'completed'`,
          [run.id]
        );
        
        const totalTasks = parseInt(taskCountResult.rows[0].count);
        const completedTasks = parseInt(completedCountResult.rows[0].count);
        
        if (completedTasks >= totalTasks && totalTasks > 0) {
          await client.query(
            `UPDATE runs SET status = 'completed', completed_at = now(), updated_at = now() WHERE id = $1`,
            [run.id]
          );
          await client.query('COMMIT');
          return { run: { ...currentRun, status: 'completed' }, toolExecution: null, approval: null, shouldContinue: false };
        }
        
        // Still has pending tasks but none ready - wait
        await client.query('COMMIT');
        return { run: currentRun, toolExecution: null, approval: null, shouldContinue: false };
      }

      // Execute the next pending task using LLM gateway
      return await this.executeTaskWithLLM(client, currentRun, pendingTask);
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    } finally {
      client.release();
    }
  }

  private async getNextPendingTask(client: PoolClient, run: RunDto): Promise<TaskDto | null> {
    if (!this.blueprintManifest) return null;

    // Get all tasks for this pipeline
    const tasksResult = await client.query(
      `SELECT * FROM tasks WHERE pipeline_id = (SELECT pipeline_id FROM runs WHERE id = $1) ORDER BY created_at`,
      [run.id]
    );

    if (tasksResult.rows.length === 0) return null;

    // Find the next task that's not completed and whose dependencies are satisfied
    for (const task of tasksResult.rows) {
      if (task.status === 'completed') continue;
      
      // Check dependencies
      const depsResult = await client.query(
        `SELECT td.depends_on_task_id, td.gate, t.status
         FROM task_dependencies td
         JOIN tasks t ON t.id = td.depends_on_task_id
         WHERE td.task_id = (SELECT id FROM tasks WHERE key = $1 AND pipeline_id = (SELECT pipeline_id FROM runs WHERE id = $2))`,
        [task.key, run.id]
      );

      let depsSatisfied = true;
      for (const dep of depsResult.rows) {
        if (dep.gate === 'all_succeeded' && dep.status !== 'completed') {
          depsSatisfied = false;
          break;
        }
        if (dep.gate === 'all_completed' && dep.status !== 'completed' && dep.status !== 'failed') {
          depsSatisfied = false;
          break;
        }
        if (dep.gate === 'any_succeeded') {
          // Check if any dependency succeeded
          const anySucceeded = depsResult.rows.some(d => d.status === 'completed');
          if (!anySucceeded) {
            depsSatisfied = false;
            break;
          }
        }
      }

      if (depsSatisfied) {
        return task as TaskDto;
      }
    }

    return null;
  }

  /**
   * After a task completes, check if any downstream tasks are now unlocked
   * and publish task_unlocked events for them.
   */
  private async checkAndPublishTaskUnlocked(client: PoolClient, run: RunDto, completedTask: TaskDto): Promise<void> {
    if (!this.blueprintManifest) return;

    // Find all tasks that depend on the completed task
    const downstreamResult = await client.query(
      `SELECT td.task_id, td.gate, t.key, t.status
       FROM task_dependencies td
       JOIN tasks t ON t.id = td.task_id
       WHERE td.depends_on_task_id = $1`,
      [completedTask.id]
    );

    for (const dep of downstreamResult.rows) {
      // Skip if already completed or running
      if (dep.status === 'completed' || dep.status === 'running') continue;

      // Check if ALL dependencies for this downstream task are now satisfied
      const allDepsResult = await client.query(
        `SELECT td2.depends_on_task_id, td2.gate, t2.status
         FROM task_dependencies td2
         JOIN tasks t2 ON t2.id = td2.depends_on_task_id
         WHERE td2.task_id = $1`,
        [dep.task_id]
      );

      let allDepsSatisfied = true;
      for (const depCheck of allDepsResult.rows) {
        if (depCheck.gate === 'all_succeeded' && depCheck.status !== 'completed') {
          allDepsSatisfied = false;
          break;
        }
        if (depCheck.gate === 'all_completed' && depCheck.status !== 'completed' && depCheck.status !== 'failed') {
          allDepsSatisfied = false;
          break;
        }
        if (depCheck.gate === 'any_succeeded') {
          const anySucceeded = allDepsResult.rows.some(d => d.status === 'completed');
          if (!anySucceeded) {
            allDepsSatisfied = false;
            break;
          }
        }
      }

      if (allDepsSatisfied && dep.status === 'pending') {
        // Mark the downstream task as ready (unlocked)
        await client.query(
          `UPDATE tasks SET status = 'ready' WHERE id = $1`,
          [dep.task_id]
        );

        // Publish task_unlocked event
        await publishProjectEvent(this.pgPool, this.redis, run.project_id, 'task_unlocked', {
          task_id: dep.task_id,
          task_key: dep.key,
          unlocked_by_task_id: completedTask.id,
          unlocked_by_task_key: completedTask.key
        });
      }
    }
  }

  private async executeTaskWithLLM(client: PoolClient, run: RunDto, task: TaskDto): Promise<StepExecutionResult> {
    // Find the blueprint task definition
    const bpTask = this.blueprintManifest?.tasks.find(t => t.key === task.key);
    if (!bpTask) {
      throw new Error(`No blueprint task definition found for ${task.key}`);
    }

    const tool = this.tools.get(bpTask.tool);
    if (!tool) {
      throw new Error(`Tool ${bpTask.tool} not registered`);
    }

    // Build tool input from task config and previous task outputs
    const toolInput = this.buildToolInput(bpTask, run);
    // Use project_id for idempotency key to match server-side task creation
    const idempotencyKey = `task_${task.key}_${run.project_id}`;

    // Check idempotency key
    const existingTe = await client.query(
      `SELECT * FROM tool_executions WHERE idempotency_key = $1`,
      [idempotencyKey]
    );

    let toolExec: ToolExecutionDto;
    let isCached = false;

    if (existingTe.rows.length > 0) {
      toolExec = existingTe.rows[0] as ToolExecutionDto;
      if (toolExec.status === 'completed' && toolExec.output) {
        isCached = true;
      } else if (toolExec.status === 'running') {
        // Crash recovery: reset running tool execution to pending for re-execution
        await client.query(
          `UPDATE tool_executions SET status = 'pending', started_at = NULL, updated_at = now() WHERE id = $1`,
          [toolExec.id]
        );
      } else if (toolExec.status === 'waiting_approval' || toolExec.status === 'approved_ready') {
        // Check if there's an approved approval for this tool execution
        const approvalCheck = await client.query(
          `SELECT * FROM approvals WHERE tool_execution_id = $1 AND status = 'approved'`,
          [toolExec.id]
        );
        if (approvalCheck.rows.length > 0) {
          // Approval already granted - execute the tool now
          const output = await tool.execute(toolExec.input as Record<string, unknown>);
          
          await client.query(
            `UPDATE tool_executions SET status = 'completed', output = $1, completed_at = now() WHERE id = $2`,
            [JSON.stringify(output), toolExec.id]
          );

          // Mark the corresponding task as completed
          await client.query(
            `UPDATE tasks SET status = 'completed', completed_at = now(), updated_at = now() WHERE id = $1`,
            [task.id]
          );

          // Store output for dependent tasks
          this.taskOutputs.set(task.key, output);

          // Publish task completed event for SSE clients
          await publishProjectEvent(this.pgPool, this.redis, run.project_id, 'task_completed', {
            task_id: task.id,
            task_key: task.key,
            tool_name: bpTask.tool,
            output
          });

          // Advance to next task in DAG
          const nextTask = await this.getNextPendingTask(client, run);
          if (nextTask) {
            await client.query(
              `UPDATE runs SET status = 'queued', current_step = current_step + 1, worker_id = NULL, lease_expires_at = NULL, updated_at = now() WHERE id = $1`,
              [run.id]
            );
          } else {
            // No more tasks - complete the run
            await client.query(
              `UPDATE runs SET status = 'completed', completed_at = now(), updated_at = now() WHERE id = $1`,
              [run.id]
            );
          }

          await client.query('COMMIT');
          return { 
            run: { ...run, status: nextTask ? 'queued' : 'completed', current_step: run.current_step + 1, worker_id: null, lease_expires_at: null }, 
            toolExecution: { ...toolExec, status: 'completed', output }, 
            approval: null, 
            shouldContinue: !!nextTask 
          };
        } else {
          // Approval still pending - re-queue run and wait for approval
          await client.query(
            `UPDATE runs SET status = 'parked_approval', updated_at = now() WHERE id = $1`,
            [run.id]
          );
          await client.query('COMMIT');
          return { 
            run: { ...run, status: 'parked_approval' }, 
            toolExecution: toolExec, 
            approval: null, 
            shouldContinue: false 
          };
        }
      }
    } else {
      // Create tool execution record
      const teResult = await client.query(
        `INSERT INTO tool_executions (run_id, step_index, tool_name, idempotency_key, tier, input, status)
         VALUES ($1, $2, $3, $4, $5, $6, 'pending')
         RETURNING *`,
        [run.id, run.current_step, bpTask.tool, idempotencyKey, bpTask.tier, JSON.stringify(toolInput)]
      );
      toolExec = teResult.rows[0] as ToolExecutionDto;
    }

    if (isCached) {
      // Use cached result - store output for dependent tasks
      this.taskOutputs.set(task.key, toolExec.output);
      
      // Mark task as completed
      await client.query(
        `UPDATE tasks SET status = 'completed', completed_at = now() WHERE id = $1`,
        [task.id]
      );

      // Check and publish task_unlocked events for downstream tasks
      await this.checkAndPublishTaskUnlocked(client, run, task);

      await client.query(
        `UPDATE runs SET current_step = current_step + 1, updated_at = now() WHERE id = $1`,
        [run.id]
      );

      await client.query('COMMIT');
      return { 
        run: { ...run, current_step: run.current_step + 1 }, 
        toolExecution: toolExec, 
        approval: null, 
        shouldContinue: true 
      };
    }

    // Reserve budget for this tool execution
    const estimatedCost = this.estimateCost(bpTask.tool, toolInput);
    const reservationResult = await this.budgetGuard.reserve(
      run.project_id,
      estimatedCost,
      `res_${toolExec.id}`,
      300,
      this.workerId
    );

    if (reservationResult.ok === -1) {
      // Cache miss - hydrate and retry
      await this.budgetGuard.hydrateFromPostgres(run.project_id);
      const retryResult = await this.budgetGuard.reserve(
        run.project_id,
        estimatedCost,
        `res_${toolExec.id}`,
        300,
        this.workerId
      );
      if (retryResult.ok !== 1) {
        throw new Error(`Budget reservation failed: ${retryResult.error}`);
      }
    } else if (reservationResult.ok === 0) {
      throw new Error(`Budget exceeded: ${reservationResult.error}`);
    }

    // Phase 1 Commit: Update tool_executions to running, create usage_ledger entry
    await client.query(
      `UPDATE tool_executions SET status = 'running', started_at = now() WHERE id = $1`,
      [toolExec.id]
    );

    // Create usage ledger entry (estimated)
    await client.query(
      `INSERT INTO usage_ledger (project_id, run_id, tool_execution_id, category, cost_usd, metadata)
       VALUES ($1, $2, $3, 'llm_tokens', $4, $5)`,
      [run.project_id, run.id, toolExec.id, estimatedCost.toString(), JSON.stringify({ estimated: true, tool: bpTask.tool, task: task.key })]
    );

    // Update task status to running
    await client.query(
      `UPDATE tasks SET status = 'running', started_at = now() WHERE id = $1`,
      [task.id]
    );

    await client.query('COMMIT');

    // Phase 2 Execute: Use LLM to determine tool calls, then execute
    let output: Record<string, unknown> = {};
    let actualCost = estimatedCost;
    let llmTokensUsed = { input: 0, output: 0, total: 0 };

    try {
      if (this.llmGateway && this.llmGateway.isConfigured()) {
        // Use LLM to get tool calls
        const systemPrompt = this.buildSystemPrompt(run, task, bpTask);
        const userPrompt = this.buildUserPrompt(run, task, bpTask);
        
        const llmResult = await this.llmGateway.runStep(systemPrompt, userPrompt, this.conversationHistory);
        
        // Update conversation history
        this.conversationHistory.push(
          { role: 'user', parts: [{ text: userPrompt }] },
          { role: 'model', parts: llmResult.toolCalls.map(tc => ({ functionCall: { name: tc.name, args: tc.args } })) }
        );

        // Execute tool calls from LLM
        if (llmResult.toolCalls.length > 0) {
          // Prefer the blueprint task's tool for this step to guarantee
          // correct tool-to-step mapping regardless of LLM tool selection
          const calledTool = this.tools.get(bpTask.tool);
          if (calledTool) {
            // Merge base toolInput args (url, to, subject, etc.) with any
            // LLM-provided args for the same tool
            const mergedArgs: Record<string, unknown> = { ...toolInput };
            for (const toolCall of llmResult.toolCalls) {
              if (toolCall.name === bpTask.tool) {
                Object.assign(mergedArgs, toolCall.args);
              }
            }
            output = await calledTool.execute(mergedArgs);
            this.taskOutputs.set(task.key, output);
          }
        } else {
          // No tool calls from LLM - execute the primary tool directly
          output = await tool.execute(toolInput);
          this.taskOutputs.set(task.key, output);
        }

        llmTokensUsed = llmResult.tokensUsed;
        actualCost = this.llmGateway.calculateCostUsd(llmTokensUsed);
      } else {
        // Deterministic fallback - execute the tool directly
        output = await tool.execute(toolInput);
        actualCost = this.calculateActualCost(bpTask.tool, output);
      }
    } catch (error) {
      // Mark as failed
      await client.query(
        `UPDATE tool_executions SET status = 'failed', error = $1, completed_at = now() WHERE id = $2`,
        [error instanceof Error ? error.message : 'Unknown error', toolExec.id]
      );
      
      await client.query(
        `UPDATE tasks SET status = 'failed', error = $1 WHERE id = $2`,
        [error instanceof Error ? error.message : 'Unknown error', task.id]
      );
      
      // Release budget reservation
      await this.budgetGuard.settle(run.project_id, 0, `res_${toolExec.id}`);
      
      throw error;
    }

    // Settle actual budget
    const settleResult = await this.budgetGuard.settle(run.project_id, actualCost, `res_${toolExec.id}`);
    if (settleResult.ok === 0) {
      throw new Error(`Budget settlement failed: ${settleResult.error}`);
    }

    // Update usage ledger with actual cost and token usage
    await client.query(
      `UPDATE usage_ledger SET cost_usd = $1, metadata = $2 
       WHERE tool_execution_id = $3 AND run_id = $4`,
      [actualCost.toString(), JSON.stringify({ 
        estimated: false, 
        tool: bpTask.tool, 
        task: task.key,
        tokens_used: llmTokensUsed
      }), toolExec.id, run.id]
    );

    // Handle based on tier
    if (tool.tier === 'M3') {
      // Build preview and request approval
      const previewJson = tool.buildPreview(toolInput);
      const previewHash = this.computePreviewHash(previewJson);

      // Check if approval already exists for this tool_execution (deduplication)
      const existingApproval = await client.query(
        `SELECT * FROM approvals WHERE tool_execution_id = $1 AND status = 'pending'`,
        [toolExec.id]
      );

      let approval: ApprovalDto;
      if (existingApproval.rows.length > 0) {
        // Approval already exists, reuse it
        approval = existingApproval.rows[0] as ApprovalDto;
      } else {
        // Create approval record
        const approvalResult = await client.query(
          `INSERT INTO approvals (run_id, tool_execution_id, kind, title, description, preview_hash, preview_json, requested_by, sla_expires_at)
           VALUES ($1, $2, 'm3_action', $3, $4, $5, $6, $7, now() + interval '1 hour')
           RETURNING *`,
          [run.id, toolExec.id, `Execute ${bpTask.tool}`, `Approval required for ${bpTask.tool} (${task.name})`, previewHash, JSON.stringify(previewJson), this.requesterId]
        );
        approval = approvalResult.rows[0] as ApprovalDto;

        // Publish project event via Redis Pub/Sub (only for new approvals)
        await publishProjectEvent(this.pgPool, this.redis, run.project_id, 'approval_requested', {
          approval_id: approval.id,
          tool: bpTask.tool,
          task: task.key
        });
      }

      // Update tool execution status
      await client.query(
        `UPDATE tool_executions SET status = 'waiting_approval' WHERE id = $1`,
        [toolExec.id]
      );

      // Update run status
      await client.query(
        `UPDATE runs SET status = 'parked_approval', updated_at = now() WHERE id = $1`,
        [run.id]
      );

      return { run: { ...run, status: 'parked_approval' }, toolExecution: { ...toolExec, status: 'waiting_approval' }, approval, shouldContinue: false };
    } else {
      // M0/M1/M2 - execute immediately
      await client.query(
        `UPDATE tool_executions SET status = 'completed', output = $1, completed_at = now() WHERE id = $2`,
        [JSON.stringify(output), toolExec.id]
      );

      // Store output for dependent tasks
      this.taskOutputs.set(task.key, output);

      // Mark task as completed
      await client.query(
        `UPDATE tasks SET status = 'completed', completed_at = now() WHERE id = $1`,
        [task.id]
      );

      // Check and publish task_unlocked events for downstream tasks
      await this.checkAndPublishTaskUnlocked(client, run, task);

      // Publish task completed event
      await publishProjectEvent(this.pgPool, this.redis, run.project_id, 'task_completed', {
        task_id: task.id,
        task_key: task.key,
        tool_name: bpTask.tool,
        output
      });

      // Check if there are more pending tasks
      const nextTask = await this.getNextPendingTask(client, run);
      if (nextTask) {
        // More tasks - re-queue the run for the next worker
        await client.query(
          `UPDATE runs SET status = 'queued', current_step = current_step + 1, worker_id = NULL, lease_expires_at = NULL, updated_at = now() WHERE id = $1`,
          [run.id]
        );
      } else {
        // No more tasks - complete the run
        await client.query(
          `UPDATE runs SET status = 'completed', completed_at = now(), updated_at = now() WHERE id = $1`,
          [run.id]
        );

        // Publish run completed event
        await publishProjectEvent(this.pgPool, this.redis, run.project_id, 'run_completed', {
          run_id: run.id,
          total_steps: run.total_steps
        });
      }

      return { 
        run: { ...run, status: nextTask ? 'queued' : 'completed', current_step: run.current_step + 1, worker_id: null, lease_expires_at: null }, 
        toolExecution: { ...toolExec, status: 'completed', output }, 
        approval: null, 
        shouldContinue: !!nextTask 
      };
    }
  }

  private buildSystemPrompt(run: RunDto, task: TaskDto, bpTask: BlueprintTask): string {
    return `You are an AI agent executing the "${bpTask.name}" task (${bpTask.tool}) in the "${this.blueprintManifest?.name}" workflow.
    
Task: ${bpTask.description}
Role: ${bpTask.role}
Tool: ${bpTask.tool} (tier: ${bpTask.tier})

Available tools: ${Array.from(this.tools.keys()).join(', ')}

Previous task outputs: ${JSON.stringify(Object.fromEntries(this.taskOutputs))}

Execute this task by calling the appropriate tool. Return tool calls only.`;
  }

  private buildUserPrompt(run: RunDto, task: TaskDto, bpTask: BlueprintTask): string {
    return `Execute Step ${run.current_step + 1}: ${bpTask.name} (${bpTask.tool}). Current task: ${task.key}. Use the tool with appropriate parameters.`;
  }

  private buildToolInput(bpTask: BlueprintTask, run: RunDto): Record<string, unknown> {
    // Build input from project config, run context, and previous task outputs
    const input: Record<string, unknown> = {
      project_id: run.project_id,
      run_id: run.id,
      task_key: bpTask.key,
    };

    // Add project config values
    if (bpTask.tool === 'fetch_domain_audit') {
      input.domain = 'example.com'; // Would come from project config
    } else if (bpTask.tool === 'analyze_visibility_gaps') {
      input.audit_data = this.taskOutputs.get('collect_geo_data') || {};
    } else if (bpTask.tool === 'send_client_report') {
      const strategyOutput = (this.taskOutputs.get('analyze_and_strategize') || {}) as Record<string, unknown>;
      input.client_email = 'client@example.com';
      input.report_summary = (strategyOutput.summary as string) || (strategyOutput.executive_summary as string) || 'Audit completed';
      input.full_report = strategyOutput;
    } else if (bpTask.tool === 'm0_domain_audit') {
      input.domain = 'example.com';
    } else if (bpTask.tool === 'm3_send_client_report') {
      const auditOutput = (this.taskOutputs.get('collect_geo_data') || {}) as Record<string, unknown>;
      input.to = 'client@example.com';
      input.subject = 'Domain Audit Report';
      input.reportSummary = `Audit completed. Visibility score: ${auditOutput.visibility_score || 'N/A'}`;
    } else if (bpTask.tool === 'm0_lead_enrichment') {
      input.company_domain = 'example.com';
      input.prospect_name = 'John Doe';
      input.prospect_role = 'CTO';
    } else if (bpTask.tool === 'm1_draft_outreach') {
      const enrichmentOutput = (this.taskOutputs.get('enrich_lead') || {}) as Record<string, unknown>;
      input.enrichment_data = enrichmentOutput;
      input.campaign_goal = 'schedule a demo';
      input.tone = 'professional';
    } else if (bpTask.tool === 'm3_send_outreach_email') {
      const draftOutput = (this.taskOutputs.get('draft_outreach') || {}) as Record<string, unknown>;
      const emailSequence = (draftOutput.email_sequence as Array<{ subject: string; body: string }>) || [];
      const firstEmail = emailSequence[0] || { subject: 'Quick question', body: 'Hello' };
      const enrichmentOutput = (this.taskOutputs.get('enrich_lead') || {}) as Record<string, unknown>;
      const prospect = (enrichmentOutput.decision_maker as Record<string, unknown>) || {};
      input.to = (prospect.email as string) || 'prospect@example.com';
      input.subject = firstEmail.subject;
      input.body = firstEmail.body;
      input.prospect_name = (prospect.name as string) || 'Prospect';
    } else if (bpTask.tool === 'web.fetch') {
      input.url = process.env.LANE_A_E2E_SOURCE_URL || 'http://localhost:9899/mock-source';
    } else if (bpTask.tool === 'artifact.write') {
      const enrichmentOutput = (this.taskOutputs.get('fetch_source') || {}) as Record<string, unknown>;
      input.projectId = run.project_id;
      input.taskId = null;
      input.artifactType = 'e2e-test-report';
      input.payload = Buffer.from(JSON.stringify({
        domain: (enrichmentOutput as Record<string, unknown>).domain || 'example.com',
        fetched_at: new Date().toISOString()
      })).toString('base64');
      input.mimeType = 'application/json';
    } else if (bpTask.tool === 'email.create_draft') {
      input.to = 'test@example.com';
      input.subject = 'E2E Test Report';
      input.body = 'Please find the attached report from the E2E check.';
    } else if (bpTask.tool === 'email.send') {
      input.projectId = run.project_id;
      input.to = 'test@example.com';
      input.subject = 'E2E Test Report';
      input.body = 'Please find the attached report from the E2E check.';
      input.provider = 'sendgrid';
      input.from = 'sender@doddle.local';
    }

    return input;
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

  private estimateCost(toolName: string, input: Record<string, unknown>): number {
    // Mock cost estimation
    const costs: Record<string, number> = {
      'fetch_domain_audit': 0.05,
      'fetch_ai_mentions': 0.03,
      'fetch_competitor_data': 0.04,
      'analyze_visibility_gaps': 0.08,
      'generate_recommendations': 0.06,
      'create_strategy_brief': 0.05,
      'send_client_report': 0.10,
      'schedule_follow_up': 0.02,
      'm0_domain_audit': 0.05,
      'm3_send_client_report': 0.10,
      'm0_lead_enrichment': 0.03,
      'm1_draft_outreach': 0.05,
      'm3_send_outreach_email': 0.08,
    };
    return costs[toolName] || 0.01;
  }

  private calculateActualCost(toolName: string, output: Record<string, unknown>): number {
    return this.estimateCost(toolName, {});
  }
}

export function createStepMachine(config: StepMachineConfig): StepMachine {
  return new StepMachine(config);
}
