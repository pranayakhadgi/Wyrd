/**
 * loadWorkflowEvents: the one read the projection needs from Urðr.
 * The pg pool is mocked; what is pinned is the SQL contract (parameterised,
 * ordered by the store's own sequence) and what happens to bad rows.
 */
import { describe, it, expect, vi, beforeEach } from "vitest";

vi.mock("../../db/client.js", () => ({ query: vi.fn() }));

import { query } from "../../db/client.js";
import { loadWorkflowEvents } from "../event-store.js";

const mockQuery = vi.mocked(query);
const WF = "33333333-3333-4333-8333-333333333333";

const createdPayload = {
  type: "TaskCreatedEvent",
  occurredAt: "2026-11-13T12:00:00.000Z",
  workflowId: WF,
  taskId: "A",
  name: "A",
  dependsOn: [],
  workerHint: "any",
};

beforeEach(() => vi.clearAllMocks());

describe("loadWorkflowEvents", () => {
  it("passes the workflow id as a parameter, never in the SQL text, and orders by id", async () => {
    mockQuery.mockResolvedValue({ rows: [] } as never);
    await loadWorkflowEvents(WF);

    expect(mockQuery).toHaveBeenCalledTimes(1);
    const [sql, params] = mockQuery.mock.calls[0] ?? [];
    expect(sql).toMatch(/WHERE\s+workflow_id\s*=\s*\$1/i);
    expect(sql).toMatch(/ORDER BY\s+id\s+ASC/i);
    expect(sql).not.toContain(WF);
    expect(params).toEqual([WF]);
  });

  it("parses each JSONB payload into a typed event, in log order", async () => {
    mockQuery.mockResolvedValue({
      rows: [
        { id: "1", payload: createdPayload },
        { id: "2", payload: { ...createdPayload, type: "TaskStartedEvent", workerId: "w1", workerType: "go" } },
      ],
    } as never);

    const { events, invalid } = await loadWorkflowEvents(WF);
    expect(events.map((e) => e.type)).toEqual(["TaskCreatedEvent", "TaskStartedEvent"]);
    expect(invalid).toEqual([]);
  });

  it("returns rows that fail the schema as `invalid`, with the row id, instead of throwing", async () => {
    mockQuery.mockResolvedValue({
      rows: [
        { id: "1", payload: createdPayload },
        { id: "2", payload: { type: "TaskCompletedEvent", workflowId: WF } },
      ],
    } as never);

    const { events, invalid } = await loadWorkflowEvents(WF);
    expect(events).toHaveLength(1);
    expect(invalid).toHaveLength(1);
    expect(invalid[0]?.rowId).toBe("2");
  });

  it("propagates database errors — an unreachable store is not an empty workflow", async () => {
    mockQuery.mockRejectedValue(new Error("ECONNREFUSED"));
    await expect(loadWorkflowEvents(WF)).rejects.toThrow("ECONNREFUSED");
  });
});
