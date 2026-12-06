import { describe, expect, it } from "vitest";
import { parseUUID4 } from "../../api/client";
import type { MetricFloat, Run } from "../../api/runs";
import { type RunMetricHistory, toComparisonChartData } from "./comparisonChartData";

const runA: Run = {
  id: parseUUID4("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
  experiment_id: 1,
  name: "run-a",
  model_name: "model",
  status: "completed",
  created_at: "2026-12-05T00:00:00Z",
  started_at: null,
  finished_at: null,
};

const runB: Run = {
  ...runA,
  id: parseUUID4("b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
  name: "run-b",
};

function metric(run: Run, id: number, step: number, value: number): MetricFloat {
  return { id, run_id: run.id, name: "loss", step, value, recorded_at: "2026-12-05T00:00:00Z" };
}

function history(run: Run, points: MetricFloat[]): RunMetricHistory {
  return { run, metrics: points };
}

describe("comparison chart alignment", () => {
  it("uses undefined for alignment holes so differently sampled runs stay continuous", () => {
    const histories = [
      history(runA, [metric(runA, 1, 0, 0), metric(runA, 2, 2, 2), metric(runA, 3, 4, 4)]),
      history(runB, [metric(runB, 4, 1, 10), metric(runB, 5, 3, 30), metric(runB, 6, 5, 50)]),
    ];

    expect(toComparisonChartData(histories, "loss")).toStrictEqual([
      [0, 1, 2, 3, 4, 5],
      [0, undefined, 2, undefined, 4, undefined],
      [undefined, 10, undefined, 30, undefined, 50],
    ]);
  });

  it("uses null only for a genuine gap inside a run's recorded range", () => {
    const histories = [
      history(runA, [metric(runA, 1, 0, 0), metric(runA, 2, 2, 2), metric(runA, 3, 10, 10), metric(runA, 4, 12, 12)]),
      history(runB, [metric(runB, 5, 6, 6)]),
    ];

    expect(toComparisonChartData(histories, "loss")).toStrictEqual([
      [0, 2, 6, 10, 12],
      [0, 2, null, 10, 12],
      [undefined, undefined, 6, undefined, undefined],
    ]);
  });

  it("adds a break step when no selected run sampled inside a genuine gap", () => {
    const histories = [
      history(runA, [metric(runA, 1, 0, 0), metric(runA, 2, 2, 2), metric(runA, 3, 10, 10), metric(runA, 4, 12, 12)]),
    ];

    expect(toComparisonChartData(histories, "loss")).toStrictEqual([
      [0, 2, 4, 10, 12],
      [0, 2, null, 10, 12],
    ]);
  });
});
