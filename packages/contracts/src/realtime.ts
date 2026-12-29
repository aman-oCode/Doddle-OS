export interface RealtimeEvent<T = unknown> {
  type: string;
  payload: T;
  timestamp: string;
  project_id: string;
  seq: number;
}

export interface RunStateEvent extends RealtimeEvent<RunStatePayload> {
  type: 'run_state';
}

export interface RunStatePayload {
  run_id: string;
  status: import('./index.js').RunStatus;
  current_step: number;
  total_steps: number;
  step_results: import('./index.js').StepResult[];
  current_tool_execution: import('./index.js').ToolExecutionDto | null;
  pending_approval: import('./index.js').ApprovalDto | null;
  updated_at: string;
}

export interface ApprovalEvent extends RealtimeEvent<ApprovalPayload> {
  type: 'approval';
}

export interface ApprovalPayload {
  approval_id: string;
  run_id: string;
  status: import('./index.js').ApprovalStatus;
  decided_by: string | null;
  decided_at: string | null;
  decision_reason: string | null;
}

export interface ToolExecutionEvent extends RealtimeEvent<ToolExecutionPayload> {
  type: 'tool_execution';
}

export interface ToolExecutionPayload {
  tool_execution_id: string;
  run_id: string;
  step_index: number;
  tool_name: string;
  status: import('./index.js').ToolExecStatus;
  output: Record<string, unknown> | null;
  error: string | null;
}

export interface BudgetEvent extends RealtimeEvent<BudgetPayload> {
  type: 'budget';
}

export interface BudgetPayload {
  project_id: string;
  reserved_usd: string;
  settled_usd: string;
  cap_usd: string;
  remaining_usd: string;
}