import { render, waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { parseUUID4 } from "../../api/client";
import type { MetricFloat, Run } from "../../api/runs";
import { ComparisonChart } from "./ComparisonChart";
import { CHART_POINT_TARGET } from "./chartData";
import type { RunMetricHistory } from "./comparisonChartData";

const chartMocks = vi.hoisted(() => ({
  constructor: vi.fn(),
  chart: { destroy: vi.fn(), setData: vi.fn(), setSize: vi.fn() },
}));

vi.mock("uplot", () => ({
  default: class UPlotMock {
    constructor(options: unknown, data: unknown, root: HTMLElement) {
      chartMocks.constructor(options, data, root);
      return chartMocks.chart;
    }
  },
}));

class ResizeObserverMock {
  callback: ResizeObserverCallback;

  constructor(callback: ResizeObserverCallback) {
    this.callback = callback;
  }

  observe(target: Element) {
    this.callback([{ target, contentRect: { width: 640 } } as ResizeObserverEntry], this as unknown as ResizeObserver);
  }

  disconnect() {
    // No external resources are created by this observer mock.
  }
}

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

const runB: Run = { ...runA, id: parseUUID4("b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"), name: "run-b" };

function metric(run: Run, id: number, value: number): MetricFloat {
  return { id, run_id: run.id, name: "loss", step: id, value, recorded_at: "2026-12-05T00:00:00Z" };
}

function history(run: Run, point: MetricFloat): RunMetricHistory {
  return { run, metrics: [point] };
}

describe("ComparisonChart lifecycle", () => {
  beforeEach(() => {
    chartMocks.constructor.mockClear();
    chartMocks.chart.destroy.mockClear();
    chartMocks.chart.setData.mockClear();
    chartMocks.chart.setSize.mockClear();
    vi.stubGlobal("ResizeObserver", ResizeObserverMock);
  });

  it("keeps the chart instance across data and parent-only rerenders", async () => {
    const firstHistory = history(runA, metric(runA, 1, 0.8));
    const { rerender, unmount } = render(<ComparisonChart histories={[firstHistory]} metricName="loss" />);

    expect(chartMocks.constructor).toHaveBeenCalledTimes(1);
    chartMocks.chart.setData.mockClear();

    // Same selected run and same values, but new object identities.
    rerender(<ComparisonChart histories={[history({ ...runA }, metric(runA, 1, 0.8))]} metricName="loss" />);

    expect(chartMocks.chart.setData).not.toHaveBeenCalled();
    expect(chartMocks.constructor).toHaveBeenCalledTimes(1);
    expect(chartMocks.chart.destroy).not.toHaveBeenCalled();

    // Data-only update: setData, no rebuild.
    rerender(<ComparisonChart histories={[history({ ...runA }, metric(runA, 1, 0.7))]} metricName="loss" />);

    await waitFor(() => expect(chartMocks.chart.setData).toHaveBeenLastCalledWith([[1], [0.7]]));
    expect(chartMocks.constructor).toHaveBeenCalledTimes(1);

    // Series identity change: rebuild.
    rerender(<ComparisonChart histories={[firstHistory, history(runB, metric(runB, 2, 0.4))]} metricName="loss" />);

    await waitFor(() => expect(chartMocks.constructor).toHaveBeenCalledTimes(2));
    expect(chartMocks.chart.destroy).toHaveBeenCalledTimes(1);

    unmount();
    expect(chartMocks.chart.destroy).toHaveBeenCalledTimes(2);
  });

  it("passes alignment holes as undefined and keeps spanGaps disabled", () => {
    render(
      <ComparisonChart
        histories={[history(runA, metric(runA, 1, 0.8)), history(runB, metric(runB, 2, 0.4))]}
        metricName="loss"
      />,
    );

    const [options, data] = chartMocks.constructor.mock.calls[0] as [{ series: { spanGaps?: boolean }[] }, unknown];

    expect(options.series.slice(1).map(({ spanGaps }) => spanGaps)).toEqual([false, false]);
    expect(data).toStrictEqual([
      [1, 2],
      [0.8, undefined],
      [undefined, 0.4],
    ]);
  });

  it("bounds the aligned data passed to uPlot for long histories", () => {
    const metrics = Array.from({ length: 24_000 }, (_, index) => metric(runA, index + 1, Math.sin(index / 10)));

    render(<ComparisonChart histories={[{ run: runA, metrics }]} metricName="loss" />);

    const data = chartMocks.constructor.mock.calls[0][1] as [number[], ...(number | null | undefined)[][]];

    expect(data[0].length).toBeLessThanOrEqual(CHART_POINT_TARGET);
    expect(data[0][0]).toBe(1);
    expect(data[0].at(-1)).toBe(24_000);
  });
});
