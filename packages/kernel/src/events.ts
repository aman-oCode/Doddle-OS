import { Pool, PoolClient } from 'pg';
import type { Redis as RedisClient } from 'ioredis';

export interface ProjectEvent {
  seq: number;
  projectId: string;
  eventType: string;
  payload: Record<string, unknown>;
  createdAt: string;
}

/**
 * Calls append_project_event in PostgreSQL to get gapless seq,
 * then publishes the event via Redis Pub/Sub.
 */
export async function publishProjectEvent(
  pgPool: Pool,
  redis: RedisClient,
  projectId: string,
  eventType: string,
  payload: Record<string, unknown>
): Promise<ProjectEvent> {
  const client = await pgPool.connect();
  try {
    // Use alias to get the seq column with correct name
    const result = await client.query(
      `SELECT append_project_event($1, $2, $3::jsonb) as seq`,
      [projectId, eventType, JSON.stringify(payload)]
    );

    // The function returns the seq, but we need the full event row
    const seq = result.rows[0]?.seq;
    if (!seq) {
      throw new Error('Failed to get sequence from append_project_event');
    }

    // Fetch the inserted event row
    const eventResult = await client.query(
      `SELECT id, project_id, seq, event_type, payload, created_at FROM project_events WHERE project_id = $1 AND seq = $2`,
      [projectId, seq]
    );

    const event = eventResult.rows[0];
    if (!event) {
      throw new Error(`Event not found after insert: projectId=${projectId}, seq=${seq}`);
    }

    const projectEvent: ProjectEvent = {
      seq: event.seq,
      projectId: event.project_id,
      eventType: event.event_type,
      payload: event.payload,
      createdAt: event.created_at
    };

    // Publish via Redis Pub/Sub
    const channel = `project:events:${projectId}`;
    await redis.publish(channel, JSON.stringify(projectEvent));

    return projectEvent;
  } finally {
    client.release();
  }
}