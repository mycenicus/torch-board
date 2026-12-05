import { parseUUID4 } from "../../api/client";
import type { MetricFloat, Run } from "../../api/runs";
import { describe, expect, it } from "vitest";
import { getComparisonMetricNames, toComparsionChartData, type RunMetricHistory } from "./comparsionChartData";

const runA: Run = {
  id: parseUUID4("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
  experiment_id: 1,
  name: "baseline",
  model_name: "model-a",
  status: "completed",
  created_at: "2026-11-23T12:00:00Z",
  started_at: null,
  finished_at: null,
};

const runB: Run = {
  ...runA,
  id: parseUUID4("b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
  name: "candidate",
};

function metric(run: Run, id: number, name: string, step: number, value: number): MetricFloat {
  return { id, run_id: run.id, name, step, value, recorded_at: "2026-11-23T12:00:00Z" };
}

function history(run: Run, metrics: MetricFloat[]): RunMetricHistory {
  return { run, metrics };
}

describe("comparison chart data", () => {
  it("maps one selected run to ordered steps and values", () => {
    expect(toComparsionChartData([history(runA, [metric(runA, 2, "loss", 4, 0.2), metric(runA, 1, "loss", 1, 0.8)])], "loss"))
      .toEqual([[1, 4], [0.8, 0.2]]);
  });

  it("aligns runs with different step ranges and leaves gaps", () => {
    const histories = [
      history(runA, [metric(runA, 1, "loss", 1, 0.8), metric(runA, 2, "loss", 3, 0.4)]),
      history(runB, [metric(runB, 3, "loss", 2, 0.6), metric(runB, 4, "loss", 3, 0.3)]),
    ];

    expect(toComparsionChartData(histories, "loss")).toEqual([
      [1, 2, 3],
      [0.8, null, 0.4],
      [null, 0.6, 0.3],
    ]);
  });

  it("keeps a run with no samples for the selected metric as an all-gap series", () => {
    const histories = [
      history(runA, [metric(runA, 1, "loss", 1, 0.8)]),
      history(runB, [metric(runB, 2, "accuracy", 1, 0.9)]),
    ];

    expect(getComparisonMetricNames(histories)).toEqual(["accuracy", "loss"]);
    expect(toComparsionChartData(histories, "loss")).toEqual([[1], [0.8], [null]]);
  });

  it("keeps the highest-ID sample when a run has duplicate steps", () => {
    const metrics = [metric(runA, 8, "loss", 2, 0.2), metric(runA, 9, "loss", 2, 0.1)];

    expect(toComparsionChartData([history(runA, metrics)], "loss")).toEqual([[2], [0.1]]);
  });
});
