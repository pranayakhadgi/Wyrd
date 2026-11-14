/**
 * Wire protocol between the event source (fake feed today, orchestrator
 * later) and the viewer. Every message carries a server-issued, strictly
 * increasing `seq`. It doubles as the SSE `id:` so EventSource resends it
 * as Last-Event-ID on reconnect, and it is the key for the single-clock
 * latency round trip: the server stamps emittedAt with ITS clock, the
 * browser echoes only `seq` after painting, and the server subtracts on
 * its own clock. No browser timestamp is ever compared to a server one.
 */
export interface ViewerTask {
  id: string;
  dependsOn: string[];
}

export type ViewerEvent =
  | { seq: number; type: "workflow"; workflowId: string; tasks: ViewerTask[] }
  | { seq: number; type: "started" | "completed"; taskId: string; worker: string; simAt: number }
  | { seq: number; type: "finished"; makespanMs: number };

/** One SSE frame. `id:` lets the browser resume with Last-Event-ID. */
export function sseFrame(ev: ViewerEvent): string {
  return `id: ${ev.seq}\nevent: wyrd\ndata: ${JSON.stringify(ev)}\n\n`;
}

/** Events the client has not seen yet, given its Last-Event-ID header. */
export function eventsAfter(log: ViewerEvent[], lastEventId: string | undefined): ViewerEvent[] {
  const last = lastEventId === undefined ? 0 : Number(lastEventId);
  if (!Number.isFinite(last)) return log;
  return log.filter((e) => e.seq > last);
}
