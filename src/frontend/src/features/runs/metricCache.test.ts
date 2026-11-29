import { describe, expect, it } from "vitest";
import { parseUUID4 } from "../../api/client";
import type { MetricFloat } from "../../api/runs";
import { mergeMetricBatches, preserveMetricCache } from "./metricCache";

const runId = parseUUID4("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");

function metric(id: number, step: number, value = id): MetricFloat {
  return {
    id,
    run_id: runId,
    name: "loss",
    value,
    step,
    recorded_at: "2026-11-29T12:00:00Z",
  };
}

describe("metric cache helpers", () => {
  it("merges an older snapshot with cached live metrics and sorts by step then ID", () => {
    const oldSnapshot = [metric(1, 1), metric(3, 3)];
    const cacheWithLiveMetric = [metric(1, 1), metric(3, 3), metric(4, 2)];

    expect(preserveMetricCache(cacheWithLiveMetric, oldSnapshot)).toEqual([metric(1, 1), metric(4, 2), metric(3, 3)]);
  });

  it("lets incoming records replace matching IDs and orders ties by ID", () => {
    expect(mergeMetricBatches([metric(2, 4, 0.2)], [metric(2, 4, 0.9), metric(1, 4)])).toEqual([
      metric(1, 4),
      metric(2, 4, 0.9),
    ]);
  });

  it("preserves incoming snapshot values when all cached IDs are present", () => {
    const cache = [metric(1, 1, 0.1)];
    const snapshot = [metric(1, 1, 0.2), metric(2, 2, 0.3)];

    expect(preserveMetricCache(cache, snapshot)).toEqual(snapshot);
  });
});
