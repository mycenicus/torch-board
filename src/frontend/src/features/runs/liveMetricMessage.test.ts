import { describe, expect, it } from "vitest";
import { parseLiveMessage } from "./liveMetricMessage";

const run = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";

function point(id: number) {
  return {
    id,
    run_id: run,
    step: 10,
    name: "loss",
    value: 0.5,
    nonfinite: 0,
    recorded_at: "2026-12-29T10:00:00Z",
  };
}

const valid = {
  type: "metric_batch",
  run_id: run,
  metrics: [point(10), point(13)],
  through_id: 13,
  last: true,
};

describe("live metric messages", () => {
  it("allows gaps in global IDs", () => {
    expect(parseLiveMessage(JSON.stringify(valid), run)).toEqual({
      kind: "batch",
      metrics: valid.metrics,
      last: true,
      throughId: 13,
    });
  });

  it.each([
    { metrics: [] },
    { metrics: [point(13), point(10)], through_id: 10 },
    { metrics: [point(13), point(13)] },
    { metrics: [point(10), { ...point(13), run_id: "other" }] },
    { metrics: [point(10), { ...point(13), value: null }] },
    { metrics: Array.from({ length: 257 }, (_, i) => point(i + 1)), through_id: 257 },
    { run_id: "other" },
    { last: "false" },
    { through_id: 99 },
  ])("rejects the whole corrupt batch: %j", (changes) => {
    expect(parseLiveMessage(JSON.stringify({ ...valid, ...changes }), run)).toEqual({ kind: "recover" });
  });

  it("retains nonfinite kinds", () => {
    const metric = { ...point(13), value: null, nonfinite: 3 };
    const message = { ...valid, metrics: [metric] };
    expect(parseLiveMessage(JSON.stringify(message), run)).toMatchObject({
      kind: "batch",
      metrics: [metric],
    });
  });
});

it("ignores old single-point frames and unrelated status events", () => {
  for (const type of ["metric_update", "run_status_update"]) {
    expect(parseLiveMessage(JSON.stringify({ type, run_id: run, metric: point(1) }), run)).toEqual({ kind: "ignore" });
  }
});

it("accepts a full non-final frame and a one-point final frame", () => {
  for (const size of [256, 1]) {
    const metrics = Array.from({ length: size }, (_, i) => point(i + 1));
    const last = size === 1;
    expect(parseLiveMessage(JSON.stringify({ ...valid, metrics, through_id: size, last }), run)).toEqual({
      kind: "batch",
      metrics,
      throughId: size,
      last,
    });
  }
});

it("requires recovery when JSON is unreadable", () => {
  expect(parseLiveMessage("{", run)).toEqual({ kind: "recover" });
});
