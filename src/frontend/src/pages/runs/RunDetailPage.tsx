import { useQuery, useQueryClient } from "@tanstack/react-query";
import { Link, useParams } from "@tanstack/react-router";
import { useEffect, useRef } from "react";
import { ApiError, parseUUID4 } from "../../api/client";
import { getRun, getRunMetrics, type RunStatus } from "../../api/runs";
import { MetricChart } from "../../features/runs/MetricChart";
import { preserveMetricCache } from "../../features/runs/metricCache";
import { useLiveRunMetrics } from "../../features/runs/useLiveRunMetricHook";

function formatDate(value: string | null): string {
  if (!value) return "-";
  const timestamp = Date.parse(value);
  return Number.isNaN(timestamp) ? "Date unavailable" : new Date(timestamp).toLocaleString();
}

function apiErrorSuffix(error: unknown): string {
  return error instanceof ApiError ? ` (HTTP ${error.status})` : "";
}

function isLiveRunStatus(status: RunStatus | undefined): boolean {
  return status === "pending" || status === "running";
}

function isTerminalRunStatus(status: RunStatus | undefined): boolean {
  return status === "completed" || status === "failed";
}

export function RunDetailPage() {
  const { runId } = useParams({ from: "/runs/$runId" });
  const queryClient = useQueryClient();

  const runQuery = useQuery({
    queryKey: ["runs", runId],
    queryFn: ({ signal }) => getRun(parseUUID4(runId), signal),
    refetchInterval: (query) => {
      const status = query.state.data?.status;
      return status === "pending" || status === "running" ? 5_000 : false;
    },
    refetchIntervalInBackground: false,
  });

  const metricsQuery = useQuery({
    queryKey: ["runs", runId, "metrics"],
    queryFn: ({ signal }) => getRunMetrics(parseUUID4(runId), signal),
    // Keep loading metrics from cached run data even when a background run
    // refetch failed. The warning above the heading explains that the data may
    // be stale.
    enabled: Boolean(runQuery.data),
    structuralSharing: preserveMetricCache,
  });

  const run = runQuery.data;
  const isLiveRun = isLiveRunStatus(run?.status);
  const liveState = useLiveRunMetrics(run?.id, isLiveRun);
  const previousRunStatusRef = useRef<RunStatus | undefined>(run?.status);
  const refetchMetrics = metricsQuery.refetch;

  useEffect(() => {
    const status = run?.status;
    const previousStatus = previousRunStatusRef.current;
    previousRunStatusRef.current = status;

    if (!isLiveRunStatus(previousStatus) || !isTerminalRunStatus(status)) return;

    // Terminal status disables the live hook. Its cleanup discards a pending
    // WebSocket batch and aborts unfinished recovery, so reconcile against the
    // authoritative history once the run has finished.
    void (async () => {
      // query-core reuses an in-flight request when there is no cached data.
      // Cancel the exact metrics request first so reconciliation always starts
      // a fresh request containing the final history.
      await queryClient.cancelQueries({ queryKey: ["runs", runId, "metrics"], exact: true });
      await refetchMetrics();
    })();
  }, [queryClient, refetchMetrics, run?.status, runId]);

  if (runQuery.isPending) {
    return (
      <section className="state-panel" aria-live="polite">
        <h1>Loading run...</h1>
      </section>
    );
  }

  if (!run) {
    const status = runQuery.error instanceof ApiError ? runQuery.error.status : undefined;

    return (
      <section className="state-panel" aria-labelledby="run-error-title">
        <h1 id="run-error-title">{status === 404 ? "Run not found" : "Could not load run"}</h1>
        <p role="alert">
          {status ? `The API request failed (HTTP ${status}).` : "Could not reach API. Check that backend is running."}
        </p>
        <button className="button" onClick={() => void runQuery.refetch()} type="button">
          Try again
        </button>
        <p>
          <Link to="/">Return to experiments</Link>
        </p>
      </section>
    );
  }

  const metricNames = [...new Set((metricsQuery.data ?? []).map((metric) => metric.name))].sort();

  return (
    <section aria-labelledby="run-title">
      <nav aria-label="Breadcrumb" className="breadcrumbs">
        <Link to="/">Experiments</Link>
        <span aria-hidden="true">/</span>
        <Link to="/experiments/$experimentId" params={{ experimentId: run.experiment_id }}>
          Experiment {run.experiment_id}
        </Link>
        <span aria-hidden="true">/</span>
        <span aria-current="page">{run.name}</span>
      </nav>

      <div className="page-heading">
        <div>
          <h1 id="run-title">{run.name}</h1>
          <p className="muted">{run.model_name}</p>
          {isLiveRun ? (
            <p aria-live="polite" className="muted">
              Live updates: {liveState}
            </p>
          ) : null}
        </div>
        <span className={`status-badge status-${run.status}`}>{run.status}</span>
      </div>

      {runQuery.isError ? (
        <p className="refresh-warning" role="status">
          Could not refresh run details{apiErrorSuffix(runQuery.error)}. Showing the last loaded data, which may be
          stale.{" "}
          <button className="text-button" onClick={() => void runQuery.refetch()} type="button">
            Retry
          </button>
        </p>
      ) : null}

      <dl className="experiment-metadata">
        <div>
          <dt>Run ID</dt>
          <dd>{run.id}</dd>
        </div>
        <div>
          <dt>Created</dt>
          <dd>{formatDate(run.created_at)}</dd>
        </div>
        <div>
          <dt>Started</dt>
          <dd>{formatDate(run.started_at)}</dd>
        </div>
        <div>
          <dt>Finished</dt>
          <dd>{formatDate(run.finished_at)}</dd>
        </div>
      </dl>

      <section aria-labelledby="metrics-title" className="runs-section">
        <h2 id="metrics-title">Metrics</h2>

        {metricsQuery.isPending ? <p aria-live="polite">Loading metrics...</p> : null}

        {metricsQuery.isError ? (
          <div className={metricsQuery.data ? "refresh-warning" : "state-panel"}>
            <p role={metricsQuery.data ? "status" : "alert"}>
              {metricsQuery.data
                ? `Could not refresh metrics${apiErrorSuffix(metricsQuery.error)}. Showing the last loaded data, which may be stale.`
                : `Could not load metrics${apiErrorSuffix(metricsQuery.error)}. Check that the backend is running.`}
            </p>
            <button
              className={metricsQuery.data ? "text-button" : "button"}
              onClick={() => void metricsQuery.refetch()}
              type="button"
            >
              Retry
            </button>
          </div>
        ) : null}

        {metricsQuery.data?.length === 0 ? (
          <div className="state-panel">
            <h3>No metrics recorded</h3>
            <p className="muted">Metrics will appear after the run reports them.</p>
          </div>
        ) : null}

        {metricsQuery.data && metricsQuery.data.length > 0 ? (
          <div className="metric-chart-grid">
            {metricNames.map((metricName) => (
              <article className="metric-card" key={metricName}>
                <h3>{metricName}</h3>
                <MetricChart metricName={metricName} metrics={metricsQuery.data} />
              </article>
            ))}
          </div>
        ) : null}
      </section>
    </section>
  );
}
