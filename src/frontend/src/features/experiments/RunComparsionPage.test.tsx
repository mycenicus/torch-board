import { fireEvent, screen, waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { jsonResponse } from "../../test/mockResponse";
import { renderApp } from "../../test/renderApp";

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

const runA = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
const runB = "b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";

function run(id: string, name: string) {
  return {
    id,
    experiment_id: 7,
    name,
    model_name: "demo-model",
    status: "completed",
    created_at: "2026-11-23T12:00:00Z",
    started_at: null,
    finished_at: null,
  };
}

const experiment = {
  id: 7,
  name: "comparison experiment",
  description: null,
  created_at: "2026-11-23T12:00:00Z",
};

function metrics(runId: string, value: number) {
  return [{
    id: 1,
    run_id: runId,
    name: "loss",
    value,
    step: 1,
    recorded_at: "2026-11-23T12:00:00Z",
  }];
}

function installResizeObserver() {
  vi.stubGlobal(
    "ResizeObserver",
    class {
      callback: ResizeObserverCallback;
      constructor(callback: ResizeObserverCallback) { this.callback = callback; }
      observe(target: Element) {
        this.callback([{ target, contentRect: { width: 640 } } as ResizeObserverEntry], this as unknown as ResizeObserver);
      }
      disconnect() { /* The observer has no external resources in this test. */ }
    },
  );
}

function setupFetch(options: { runs?: ReturnType<typeof run>[]; failMetricsOnce?: boolean } = {}) {
  let metricsFailed = false;
  const fetchMock = vi.fn((input: RequestInfo | URL) => {
    const path = String(input);
    if (path.endsWith("/api/v1/experiments/7/runs")) return Promise.resolve(jsonResponse(options.runs ?? [run(runA, "baseline"), run(runB, "candidate")]));
    if (path.endsWith("/api/v1/experiments/7")) return Promise.resolve(jsonResponse(experiment));
    if (path.includes(`/api/v1/runs/${runA}/metrics`)) {
      if (options.failMetricsOnce && !metricsFailed) {
        metricsFailed = true;
        return Promise.resolve(jsonResponse({}, 503));
      }
      return Promise.resolve(jsonResponse(metrics(runA, 0.8)));
    }
    if (path.includes(`/api/v1/runs/${runB}/metrics`)) return Promise.resolve(jsonResponse(metrics(runB, 0.4)));
    throw new Error(`Unexpected request: ${path}`);
  });
  vi.stubGlobal("fetch", fetchMock);
  return fetchMock;
}

describe("run comparison page", () => {
  beforeEach(() => {
    chartMocks.constructor.mockClear();
    chartMocks.chart.destroy.mockClear();
    chartMocks.chart.setData.mockClear();
    chartMocks.chart.setSize.mockClear();
    installResizeObserver();
  });

  it("shows loading while the experiment run list is pending", async () => {
    let resolveRuns: ((response: Response) => void) | undefined;
    const fetchMock = vi.fn((input: RequestInfo | URL) => {
      if (String(input).endsWith("/api/v1/experiments/7/runs")) {
        return new Promise<Response>((resolve) => { resolveRuns = resolve; });
      }
      return Promise.resolve(jsonResponse(experiment));
    });
    vi.stubGlobal("fetch", fetchMock);

    renderApp("/experiments/7/compare");
    expect(await screen.findByRole("heading", { name: "Loading runs..." })).toBeInTheDocument();
    resolveRuns?.(jsonResponse([]));
    expect(await screen.findByRole("heading", { name: "Compare runs" })).toBeInTheDocument();
  });

  it("shows the empty state when the experiment has no runs", async () => {
    setupFetch({ runs: [] });
    renderApp("/experiments/7/compare");

    expect(await screen.findAllByRole("heading", { name: "No runs yet" })).toHaveLength(2);
    expect(screen.getByText("Select at least one run to see its metrics.")).toBeInTheDocument();
  });

  it("loads one or more selected histories and removes a deselected run's series", async () => {
    const fetchMock = setupFetch();
    renderApp("/experiments/7/compare");

    const baseline = await screen.findByRole("checkbox", { name: /baseline/ });
    const candidate = screen.getByRole("checkbox", { name: /candidate/ });
    fireEvent.click(baseline);

    await waitFor(() => expect(chartMocks.constructor).toHaveBeenCalled());
    let lastOptions = chartMocks.constructor.mock.calls.at(-1)?.[0] as { series: { label?: string }[] };
    expect(lastOptions.series).toHaveLength(2);
    expect(lastOptions.series[1].label).toContain("baseline");
    expect(fetchMock).toHaveBeenCalledWith(`/api/v1/runs/${runA}/metrics`, expect.anything());

    fireEvent.click(candidate);
    await waitFor(() => {
      lastOptions = chartMocks.constructor.mock.calls.at(-1)?.[0] as { series: { label?: string }[] };
      expect(lastOptions.series).toHaveLength(3);
      expect(lastOptions.series[2].label).toContain("candidate");
    });
    expect(fetchMock).toHaveBeenCalledWith(`/api/v1/runs/${runB}/metrics`, expect.anything());

    fireEvent.click(candidate);
    await waitFor(() => {
      lastOptions = chartMocks.constructor.mock.calls.at(-1)?.[0] as { series: { label?: string }[] };
      expect(lastOptions.series).toHaveLength(2);
      expect(lastOptions.series[1].label).toContain("baseline");
    });
  });

  it("reports a selected run metric failure and retries it", async () => {
    setupFetch({ failMetricsOnce: true });
    renderApp("/experiments/7/compare");
    fireEvent.click(await screen.findByRole("checkbox", { name: /baseline/ }));

    expect(await screen.findByRole("alert")).toHaveTextContent("Could not load metrics");
    fireEvent.click(screen.getByRole("button", { name: "Retry baseline" }));
    expect(await screen.findByLabelText("loss comparsion chart")).toBeInTheDocument();
  });

  it("limits the selection to six runs", async () => {
    const runs = Array.from({ length: 7 }, (_, index) => run(
      `a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a1${index}`,
      `run-${index + 1}`,
    ));
    setupFetch({ runs });
    renderApp("/experiments/7/compare");

    const checkboxes = await screen.findAllByRole("checkbox");
    for (const checkbox of checkboxes.slice(0, 6)) fireEvent.click(checkbox);
    expect(checkboxes[6]).toBeDisabled();
  });
});
