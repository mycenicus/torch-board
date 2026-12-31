import { act, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { parseUUID4 } from "../../api/client";
import type { MetricFloat } from "../../api/runs";
import * as runsApi from "../../api/runs";
import { MockWebSocket } from "../../test/MockWebSocket";
import { jsonResponse } from "../../test/mockResponse";
import { renderApp } from "../../test/renderApp";

vi.mock("../../features/runs/MetricChart", () => ({
  MetricChart: ({ metricName }: { metricName: string }) => <div aria-label={`${metricName} chart`} />,
}));

const runId = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";

const run = {
  id: runId,
  experiment_id: 4,
  name: "baseline run",
  model_name: "resnet",
  status: "completed",
  created_at: "2026-11-23T12:00:00Z",
  started_at: "2026-11-23T12:01:00Z",
  finished_at: "2026-11-23T12:05:00Z",
};

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((resolvePromise) => {
    resolve = resolvePromise;
  });
  return { promise, resolve };
}

function stubRunFetch(metricsResponse: Response = jsonResponse([]), runResponse = run) {
  const fetchMock = vi.fn((input: RequestInfo | URL) => {
    const path = String(input);
    if (path.endsWith("/metrics")) return Promise.resolve(metricsResponse);
    return Promise.resolve(jsonResponse(runResponse));
  });
  vi.stubGlobal("fetch", fetchMock);
  return fetchMock;
}

beforeEach(() => {
  MockWebSocket.instances = [];
  vi.stubGlobal("WebSocket", MockWebSocket);
  vi.spyOn(runsApi, "getRunMetricsAfter").mockResolvedValue([]);
});

afterEach(() => {
  vi.restoreAllMocks();
});

describe("run detail route", () => {
  it("opens a run from the experiment run list", async () => {
    const experiment = {
      id: 4,
      name: "vision experiment",
      description: null,
      created_at: run.created_at,
    };
    const fetchMock = vi.fn((input: RequestInfo | URL) => {
      const path = String(input);
      if (path.endsWith("/experiments/4/runs")) return Promise.resolve(jsonResponse([run]));
      if (path.endsWith("/experiments/4")) return Promise.resolve(jsonResponse(experiment));
      if (path.endsWith("/metrics")) return Promise.resolve(jsonResponse([]));
      return Promise.resolve(jsonResponse(run));
    });
    vi.stubGlobal("fetch", fetchMock);
    const user = userEvent.setup();

    renderApp("/experiments/4");

    await user.click(await screen.findByRole("link", { name: "baseline run" }));

    expect(await screen.findByRole("heading", { name: "baseline run" })).toBeInTheDocument();
    expect(fetchMock).toHaveBeenCalledWith(`/api/v1/runs/${runId}`, expect.anything());
  });

  it("shows run metadata and a chart for each metric name", async () => {
    const fetchMock = stubRunFetch(
      jsonResponse([
        { id: 1, run_id: runId, name: "loss", value: 0.25, step: 4, recorded_at: run.created_at },
        { id: 2, run_id: runId, name: "accuracy", value: 0.9, step: 4, recorded_at: run.created_at },
      ]),
    );

    renderApp(`/runs/${runId}`);

    expect(await screen.findByRole("heading", { name: "baseline run" })).toBeInTheDocument();
    expect(screen.getByText("resnet")).toBeInTheDocument();
    expect(screen.getByText("completed")).toBeInTheDocument();
    expect(await screen.findByLabelText("loss chart")).toBeInTheDocument();
    expect(screen.getByLabelText("accuracy chart")).toBeInTheDocument();
    expect(fetchMock).toHaveBeenCalledWith(`/api/v1/runs/${runId}`, expect.anything());
    expect(fetchMock).toHaveBeenCalledWith(`/api/v1/runs/${runId}/metrics`, expect.anything());
  });

  it.each(["pending", "running"] as const)("shows live connection status for a %s run", async (status) => {
    stubRunFetch(jsonResponse([]), { ...run, status });

    renderApp(`/runs/${runId}`);

    expect(await screen.findByRole("heading", { name: "baseline run" })).toBeInTheDocument();
    expect(screen.getByText("Live updates: connecting")).toBeInTheDocument();
    expect(MockWebSocket.instances).toHaveLength(1);
  });

  it.each(["completed", "failed"] as const)("hides live connection status for a %s run", async (status) => {
    stubRunFetch(jsonResponse([]), { ...run, status });

    renderApp(`/runs/${runId}`);

    expect(await screen.findByRole("heading", { name: "baseline run" })).toBeInTheDocument();
    expect(screen.queryByText(/^Live updates:/)).not.toBeInTheDocument();
    expect(MockWebSocket.instances).toHaveLength(0);
  });

  it("preserves a live metric when a delayed historical snapshot completes", async () => {
    const snapshotResponse = deferred<Response>();
    const liveRun = { ...run, status: "running" };
    const fetchMock = vi.fn((input: RequestInfo | URL) => {
      const path = String(input);
      if (path.endsWith(`/runs/${runId}/metrics`)) return snapshotResponse.promise;
      if (path.endsWith(`/runs/${runId}`)) return Promise.resolve(jsonResponse(liveRun));
      return Promise.resolve(jsonResponse([]));
    });
    vi.stubGlobal("fetch", fetchMock);

    const { queryClient } = renderApp(`/runs/${runId}`);
    const cacheKey = ["runs", runId, "metrics"] as const;
    const incomingMetric: MetricFloat = {
      id: 44,
      run_id: parseUUID4(runId),
      name: "loss",
      value: 0.125,
      step: 44,
      recorded_at: run.created_at,
    };

    expect(await screen.findByRole("heading", { name: "baseline run" })).toBeInTheDocument();
    await waitFor(() => expect(MockWebSocket.instances).toHaveLength(1));

    const socket = MockWebSocket.instances[0];
    act(() => socket.open());
    expect(await screen.findByText("Live updates: live")).toBeInTheDocument();
    act(() => {
      socket.sendMessage(
        JSON.stringify({
          type: "metric_batch",
          run_id: runId,
          metrics: [incomingMetric],
          through_id: incomingMetric.id,
          last: true,
        }),
      );
    });

    await waitFor(() => expect(queryClient.getQueryData(cacheKey)).toEqual([incomingMetric]));

    await act(async () => {
      snapshotResponse.resolve(jsonResponse([]));
      await snapshotResponse.promise;
    });

    await waitFor(() => expect(queryClient.getQueryData(cacheKey)).toEqual([incomingMetric]));
    expect(await screen.findByLabelText("loss chart")).toBeInTheDocument();
  });

  it("shows an empty state when the run has no metrics", async () => {
    stubRunFetch();

    renderApp(`/runs/${runId}`);

    expect(await screen.findByRole("heading", { name: "No metrics recorded" })).toBeInTheDocument();
  });

  it("shows a not-found state when the run does not exist", async () => {
    const fetchMock = vi.fn().mockResolvedValue(jsonResponse({}, 404));
    vi.stubGlobal("fetch", fetchMock);

    renderApp(`/runs/${runId}`);

    expect(await screen.findByRole("heading", { name: "Run not found" })).toBeInTheDocument();
    expect(fetchMock).toHaveBeenCalledTimes(1);
  });

  it("shows a separate error when metrics cannot be loaded", async () => {
    stubRunFetch(jsonResponse({}, 503));

    renderApp(`/runs/${runId}`);

    expect(await screen.findByRole("heading", { name: "baseline run" })).toBeInTheDocument();
    expect(await screen.findByRole("alert")).toHaveTextContent("HTTP 503");
  });

  it("keeps cached run details visible when a run refetch fails", async () => {
    let runResponse = jsonResponse(run);
    vi.stubGlobal(
      "fetch",
      vi.fn((input: RequestInfo | URL) => {
        const path = String(input);
        if (path.endsWith("/metrics")) {
          return Promise.resolve(
            jsonResponse([{ id: 1, run_id: runId, name: "loss", value: 0.25, step: 4, recorded_at: run.created_at }]),
          );
        }

        return Promise.resolve(runResponse);
      }),
    );
    const { queryClient } = renderApp(`/runs/${runId}`);

    expect(await screen.findByRole("heading", { name: "baseline run" })).toBeInTheDocument();
    expect(await screen.findByLabelText("loss chart")).toBeInTheDocument();

    runResponse = jsonResponse({}, 503);
    await act(async () => {
      await queryClient.refetchQueries({ queryKey: ["runs", runId], exact: true });
    });

    await waitFor(() =>
      expect(screen.getByRole("status")).toHaveTextContent(
        "Could not refresh run details (HTTP 503). Showing the last loaded data, which may be stale.",
      ),
    );
    expect(screen.getByRole("heading", { name: "baseline run" })).toBeInTheDocument();
    expect(screen.getByLabelText("loss chart")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Retry" })).toBeInTheDocument();
  });

  it("keeps cached metrics visible when a metrics refetch fails", async () => {
    let metricsResponse = jsonResponse([
      { id: 1, run_id: runId, name: "loss", value: 0.25, step: 4, recorded_at: run.created_at },
    ]);
    vi.stubGlobal(
      "fetch",
      vi.fn((input: RequestInfo | URL) => {
        const path = String(input);
        if (path.endsWith("/metrics")) return Promise.resolve(metricsResponse);

        return Promise.resolve(jsonResponse(run));
      }),
    );
    const { queryClient } = renderApp(`/runs/${runId}`);

    expect(await screen.findByLabelText("loss chart")).toBeInTheDocument();

    metricsResponse = jsonResponse({}, 503);
    await act(async () => {
      await queryClient.refetchQueries({ queryKey: ["runs", runId, "metrics"], exact: true });
    });

    await waitFor(() =>
      expect(screen.getByRole("status")).toHaveTextContent(
        "Could not refresh metrics (HTTP 503). Showing the last loaded data, which may be stale.",
      ),
    );
    expect(screen.getByLabelText("loss chart")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Retry" })).toBeInTheDocument();
  });

  it("rejects malformed UUIDs before calling the API", async () => {
    const fetchMock = vi.fn();
    vi.stubGlobal("fetch", fetchMock);

    renderApp("/runs/not-a-uuid");

    expect(await screen.findByRole("heading", { name: "Page not found" })).toBeInTheDocument();
    expect(fetchMock).not.toHaveBeenCalled();
  });

  it("refetches final metrics when run polling detects a terminal status", async () => {
    const cacheKey = ["runs", runId, "metrics"] as const;
    const initialMetric: MetricFloat = {
      id: 10,
      run_id: parseUUID4(runId),
      name: "loss",
      value: 0.1,
      step: 10,
      recorded_at: run.created_at,
    };
    const finalMetric: MetricFloat = {
      id: 11,
      run_id: parseUUID4(runId),
      name: "loss",
      value: 0.2,
      step: 11,
      recorded_at: run.created_at,
    };

    let runResponse = jsonResponse({ ...run, status: "running" });
    let metricsRequestCount = 0;

    vi.stubGlobal(
      "fetch",
      vi.fn((input: RequestInfo | URL) => {
        const path = String(input);

        if (path.endsWith("/metrics")) {
          metricsRequestCount += 1;
          return Promise.resolve(
            jsonResponse(metricsRequestCount === 1 ? [initialMetric] : [initialMetric, finalMetric]),
          );
        }

        return Promise.resolve(runResponse);
      }),
    );

    const { queryClient } = renderApp(`/runs/${runId}`);

    expect(await screen.findByLabelText("loss chart")).toBeInTheDocument();
    await waitFor(() => expect(MockWebSocket.instances).toHaveLength(1));

    const socket = MockWebSocket.instances[0];
    act(() => socket.open());
    expect(await screen.findByText("Live updates: live")).toBeInTheDocument();

    // This update is still inside the 100 ms batch window when the run finishes.
    act(() => {
      socket.sendMessage(
        JSON.stringify({
          type: "metric_batch",
          run_id: runId,
          metrics: [finalMetric],
          through_id: finalMetric.id,
          last: false,
        }),
      );
    });

    expect(queryClient.getQueryData(cacheKey)).toEqual([initialMetric]);
    runResponse = jsonResponse({ ...run, status: "completed" });
    await act(async () => {
      await queryClient.refetchQueries({ queryKey: ["runs", runId], exact: true });
    });

    await waitFor(() => expect(metricsRequestCount).toBe(2));
    await waitFor(() => expect(queryClient.getQueryData(cacheKey)).toEqual([initialMetric, finalMetric]));
  });

  it("cancels an unresolved initial metrics request before reconciling", async () => {
    const cacheKey = ["runs", runId, "metrics"] as const;
    const finalMetric: MetricFloat = {
      id: 11,
      run_id: parseUUID4(runId),
      name: "loss",
      value: 0.2,
      step: 11,
      recorded_at: run.created_at,
    };
    const initialSnapshot = deferred<Response>();

    let runResponse = jsonResponse({ ...run, status: "running" });
    let metricsRequestCount = 0;

    vi.stubGlobal(
      "fetch",
      vi.fn((input: RequestInfo | URL) => {
        const path = String(input);

        if (path.endsWith("/metrics")) {
          metricsRequestCount += 1;
          return metricsRequestCount === 1 ? initialSnapshot.promise : Promise.resolve(jsonResponse([finalMetric]));
        }

        return Promise.resolve(runResponse);
      }),
    );

    const { queryClient } = renderApp(`/runs/${runId}`);

    expect(await screen.findByRole("heading", { name: "baseline run" })).toBeInTheDocument();
    await waitFor(() => expect(metricsRequestCount).toBe(1));
    expect(screen.queryByLabelText("loss chart")).not.toBeInTheDocument();

    runResponse = jsonResponse({ ...run, status: "completed" });
    await act(async () => {
      await queryClient.refetchQueries({ queryKey: ["runs", runId], exact: true });
    });

    await waitFor(() => expect(metricsRequestCount).toBe(2));
    expect(await screen.findByLabelText("loss chart")).toBeInTheDocument();
    await waitFor(() => expect(queryClient.getQueryData(cacheKey)).toEqual([finalMetric]));
  });
});
