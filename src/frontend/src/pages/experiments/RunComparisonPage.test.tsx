import { act, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import { parseUUID4 } from "../../api/client";
import type { MetricFloat, Run } from "../../api/runs";
import { jsonResponse } from "../../test/mockResponse";
import { renderApp } from "../../test/renderApp";

vi.mock("../../features/runs/ComparisonChart", () => ({
  ComparisonChart: ({ histories, metricName }: { histories: Array<{ run: { id: string } }>; metricName: string }) => (
    <div aria-label={`${metricName} comparison chart`} data-run-count={histories.length} />
  ),
}));

const experiment = {
  id: 7,
  name: "comparison experiment",
  description: null,
  created_at: "2026-12-05T00:00:00Z",
};

function makeRun(id: string, name: string): Run {
  return {
    id: parseUUID4(id),
    experiment_id: experiment.id,
    name,
    model_name: "resnet",
    status: "completed",
    created_at: experiment.created_at,
    started_at: null,
    finished_at: null,
  };
}

const runA = makeRun("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "baseline");
const runB = makeRun("b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "failing run");
const runC = makeRun("c0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "candidate");

function metric(run: Run, id: number, name: string, step: number, value: number): MetricFloat {
  return {
    id,
    run_id: run.id,
    name,
    step,
    value,
    recorded_at: experiment.created_at,
  };
}

type MetricsResponder = () => Promise<Response> | Response;

function stubComparisonFetch(metricsResponders: Record<string, MetricsResponder>) {
  const fetchMock = vi.fn((input: RequestInfo | URL) => {
    const path = String(input);

    if (path.endsWith("/experiments/7")) return Promise.resolve(jsonResponse(experiment));
    if (path.endsWith("/experiments/7/runs")) return Promise.resolve(jsonResponse([runA, runB, runC]));

    for (const [runId, respond] of Object.entries(metricsResponders)) {
      if (path.endsWith(`/runs/${runId}/metrics`)) return Promise.resolve(respond());
    }

    return Promise.resolve(jsonResponse({}, 404));
  });

  vi.stubGlobal("fetch", fetchMock);
  return fetchMock;
}

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((resolvePromise) => {
    resolve = resolvePromise;
  });
  return { promise, resolve };
}

describe("run comparison metrics failures", () => {
  it("keeps charts for successful runs when another selected run fails", async () => {
    stubComparisonFetch({
      [runA.id]: () => jsonResponse([metric(runA, 1, "loss", 1, 0.5)]),
      [runB.id]: () => jsonResponse({}, 503),
    });

    const user = userEvent.setup();
    renderApp("/experiments/7/compare");

    await user.click(await screen.findByRole("checkbox", { name: /baseline/ }));
    await user.click(screen.getByRole("checkbox", { name: /failing run/ }));

    expect(await screen.findByRole("heading", { name: "Partial comparison" })).toBeInTheDocument();
    expect(screen.getByText(/1 of 2 selected runs/)).toBeInTheDocument();
    expect(screen.getByRole("alert")).toHaveTextContent('Metrics for "failing run" could not be loaded');
    expect(screen.getByRole("alert")).toHaveTextContent("HTTP 503");
    expect(screen.getByLabelText("loss comparison chart")).toHaveAttribute("data-run-count", "1");
    expect(screen.getByRole("button", { name: "Retry failing run" })).toBeInTheDocument();
  });

  it("shows a full error and no empty state when every selected run fails", async () => {
    stubComparisonFetch({
      [runA.id]: () => jsonResponse({}, 503),
      [runB.id]: () => jsonResponse({}, 502),
    });

    const user = userEvent.setup();
    renderApp("/experiments/7/compare");

    await user.click(await screen.findByRole("checkbox", { name: /baseline/ }));
    await user.click(screen.getByRole("checkbox", { name: /failing run/ }));

    expect(await screen.findByRole("heading", { name: "Selected run metrics unavailable" })).toBeInTheDocument();
    expect(screen.queryByLabelText(/comparison chart/)).not.toBeInTheDocument();
    expect(screen.queryByText("No metrics recorded for the runs that loaded")).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Retry baseline" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Retry failing run" })).toBeInTheDocument();
  });

  it("keeps successful charts visible while a failed run is retried", async () => {
    // if one chart fails whole grid should stay visible
    const retryResponse = deferred<Response>();
    let failingRunRequests = 0;

    stubComparisonFetch({
      [runA.id]: () => jsonResponse([metric(runA, 1, "loss", 1, 0.5)]),
      [runB.id]: () => {
        failingRunRequests += 1;
        return failingRunRequests === 1 ? jsonResponse({}, 503) : retryResponse.promise;
      },
    });

    const user = userEvent.setup();
    renderApp("/experiments/7/compare");

    await user.click(await screen.findByRole("checkbox", { name: /baseline/ }));
    await user.click(screen.getByRole("checkbox", { name: /failing run/ }));

    const retryButton = await screen.findByRole("button", { name: "Retry failing run" });
    expect(screen.getByLabelText("loss comparison chart")).toHaveAttribute("data-run-count", "1");

    await user.click(retryButton);

    expect(screen.getByLabelText("loss comparison chart")).toHaveAttribute("data-run-count", "1");
    expect(await screen.findByText(/Loading metrics for "failing run"/)).toBeInTheDocument();
    expect(screen.queryByRole("heading", { name: "Partial comparison" })).not.toBeInTheDocument();

    await act(async () => {
      retryResponse.resolve(jsonResponse([metric(runB, 2, "loss", 2, 0.4)]));
      await retryResponse.promise;
    });

    await waitFor(() => expect(screen.getByLabelText("loss comparison chart")).toHaveAttribute("data-run-count", "2"));
  });
});
