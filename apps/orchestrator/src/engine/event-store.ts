/**
 * Reading from Urðr (the Postgres `events` table) for the projection.
 *
 * Rows come back in `id` order, which is the store's own append order. That
 * order is the order the fold applies them in. It is not `occurredAt` order,
 * because occurredAt comes from worker clocks and is only recorded, never
 * trusted for ordering.
 */
import { WyrdEventSchema, type WyrdEvent } from "@wyrd/event-schemas";
import { query } from "../db/client.js";

/** A row whose payload does not match the shared schema. */
export interface InvalidEventRow {
  /** events.id, as text (BIGSERIAL comes back from pg as a string). */
  rowId: string;
  reason: string;
}

export interface LoadedEvents {
  events: WyrdEvent[];
  invalid: InvalidEventRow[];
}

/**
 * Every event for one workflow, in append order. A row that fails schema
 * validation is returned in `invalid` rather than throwing, so one bad row
 * neither hides the rest of the workflow nor disappears silently. Database
 * errors propagate: an unreachable store is not an empty workflow.
 */
export async function loadWorkflowEvents(workflowId: string): Promise<LoadedEvents> {
  const { rows } = await query<{ id: string; payload: unknown }>(
    `SELECT id, payload
       FROM events
      WHERE workflow_id = $1
      ORDER BY id ASC`,
    [workflowId]
  );

  const events: WyrdEvent[] = [];
  const invalid: InvalidEventRow[] = [];
  for (const row of rows) {
    const parsed = WyrdEventSchema.safeParse(row.payload);
    if (parsed.success) {
      events.push(parsed.data);
    } else {
      invalid.push({
        rowId: String(row.id),
        reason: parsed.error.issues.map((i) => `${i.path.join(".") || "(root)"}: ${i.message}`).join("; "),
      });
    }
  }
  return { events, invalid };
}
