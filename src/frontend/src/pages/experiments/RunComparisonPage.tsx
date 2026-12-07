import { useQueries, useQuery } from "@tanstack/react-query";
import { Link, useParams } from "@tanstack/react-router";
import { useState } from "react";
import { ApiError, parseUUID4 } from "../../api/client";
import { getExperiment, getRuns } from "../../api/experiments";
import { getRunMetrics } from "../../api/runs";
import { ComparisonChart } from "../../features/runs/ComparisonChart";
import { getComparisonMetricNames, type RunMetricHistory } from "../../features/runs/comparisonChartData";

function formatRunNames(runs: Array<{ name: string }>): string {
  return runs.map(({ name }) => `"${name}"`).join(", ");
}

function getFailureHeading(hasMissingMetrics: boolean, hasCharts: boolean): string {
  if (!hasMissingMetrics) return "Could not refresh selected run metrics";

  return hasCharts ? "Partial comparison" : "Selected run metrics unavailable";
}

function describeMetricsError(error: unknown): string {
  return error instanceof ApiError ? `request failed (HTTP ${error.status})` : "could not reach the API";
}

const MAX_SELECTED_RUNS = 6;

export function RunComparisonPage() {
  const { experimentId } = useParams({ from: "/experiments/$experimentId/compare" });
  const [selectedIds, setSelectedIds] = useState<string[]>([]);

  const experimentQuery = useQuery({
    queryKey: ["experiments", experimentId],
    queryFn: ({ signal }) => getExperiment(experimentId, signal),
  });
  const runsQuery = useQuery({
    queryKey: ["experiments", experimentId, "runs"],
    queryFn: ({ signal }) => getRuns(experimentId, signal),
  });

  const selectedRuns = (runsQuery.data ?? []).filter((run) => selectedIds.includes(run.id));
  const metricsQueries = useQueries({
    queries: selectedRuns.map((run) => ({
      queryKey: ["runs", run.id, "metrics"],
      queryFn: ({ signal }: { signal: AbortSignal }) => getRunMetrics(parseUUID4(run.id), signal),
    })),
  });

  if (experimentQuery.isPending || runsQuery.isPending) {
    return (
      <section aria-live="polite" className="state-panel">
        <h1>Loading runs...</h1>
      </section>
    );
  }

  if (experimentQuery.isError || runsQuery.isError || !experimentQuery.data || !runsQuery.data) {
    const error = experimentQuery.error ?? runsQuery.error;
    const status = error instanceof ApiError ? error.status : undefined;

    return (
      <section aria-labelledby="comparison-error-title" className="state-panel">
        <h1 id="comparison-error-title">Could not load comparison setup</h1>
        <p role="alert">{status ? `The API request failed (HTTP ${status}).` : "Could not reach the API."}</p>
        <button
          className="button"
          onClick={() => {
            void experimentQuery.refetch();
            void runsQuery.refetch();
          }}
          type="button"
        >
          Try again
        </button>
      </section>
    );
  }

  const experiment = experimentQuery.data;
  const allRuns = runsQuery.data;
  const histories: RunMetricHistory[] = selectedRuns.flatMap((run, index) => {
    const result = metricsQueries[index];
    return result?.data ? [{ run, metrics: result.data }] : [];
  });
  const metricNames = getComparisonMetricNames(histories);
  const hasCharts = metricNames.length > 0;

  const metricsQueryFailures = selectedRuns.flatMap((run, index) => {
    const query = metricsQueries[index];
    return query?.isError ? [{ run, query }] : [];
  });
  const metricsQueryMissing = metricsQueryFailures.filter(({ query }) => query.data === undefined);
  const pendingRuns = selectedRuns.filter((_, index) => metricsQueries[index]?.isPending);
  const failureHeading = getFailureHeading(metricsQueryMissing.length > 0, hasCharts);

  function toggleRun(runId: string, checked: boolean) {
    setSelectedIds((current) => {
      if (!checked) return current.filter((id) => id !== runId);
      if (current.length >= MAX_SELECTED_RUNS || current.includes(runId)) return current;
      return [...current, runId];
    });
  }

  return (
    <section aria-labelledby="comparison-title">
      <nav aria-label="Breadcrumb" className="breadcrumbs">
        <Link to="/">Experiments</Link>
        <span aria-hidden="true">/</span>
        <Link to="/experiments/$experimentId" params={{ experimentId }}>
          {experiment.name}
        </Link>
        <span aria-hidden="true">/</span>
        <span aria-current="page">Compare runs</span>
      </nav>

      <div className="page-heading">
        <div>
          <h1 id="comparison-title">Compare runs</h1>
          <p className="muted">
            Choose up to {MAX_SELECTED_RUNS} runs from {experiment.name}.
          </p>
        </div>
      </div>

      {allRuns.length === 0 ? (
        <div className="state-panel">
          <h2>No runs yet</h2>
        </div>
      ) : (
        <fieldset className="comparison-run-list">
          <legend>Select runs</legend>
          {allRuns.map((run) => {
            const checked = selectedIds.includes(run.id);
            const limitReached = selectedIds.length >= MAX_SELECTED_RUNS && !checked;

            return (
              <label className="comparison-run-option" key={run.id}>
                <input
                  checked={checked}
                  disabled={limitReached}
                  onChange={(event) => toggleRun(run.id, event.target.checked)}
                  type="checkbox"
                />
                <span>
                  {run.name} <span className="muted">({run.model_name})</span>
                </span>
                <span className={`status-badge status-${run.status}`}>{run.status}</span>
              </label>
            );
          })}
        </fieldset>
      )}

      {selectedIds.length === 0 ? (
        <p aria-live="polite" className="muted">
          Select at least one run to see its metrics.
        </p>
      ) : null}

      {pendingRuns.length > 0 ? (
        <p aria-live="polite">
          Loading metrics for {formatRunNames(pendingRuns)}…{" "}
          {hasCharts ? `Charts currently include ${histories.length} of ${selectedRuns.length} selected runs.` : null}
        </p>
      ) : null}

      {metricsQueryFailures.length > 0 ? (
        <div className="refresh-warning" role={metricsQueryMissing.length > 0 ? "alert" : "status"}>
          <h2>{failureHeading}</h2>
          <p>
            {metricsQueryMissing.length > 0 ? (
              <>
                {hasCharts
                  ? `The charts below include ${histories.length} of ${selectedRuns.length} selected runs. `
                  : "No charts can be shown yet. "}
                Metrics for {formatRunNames(metricsQueryMissing.map(({ run }) => run))} could not be loaded.
              </>
            ) : (
              <>
                Charts use the last successfully loaded metrics for{" "}
                {formatRunNames(metricsQueryFailures.map(({ run }) => run))}, which may be stale.
              </>
            )}
          </p>
          <ul>
            {metricsQueryFailures.map(({ run, query }) => (
              <li key={run.id}>
                <span>
                  {run.name}:{" "}
                  {query.data === undefined
                    ? describeMetricsError(query.error)
                    : `could not refresh (${describeMetricsError(query.error)}); using last loaded data, which may be stale`}
                </span>{" "}
                <button className="text-button" onClick={() => void query.refetch()} type="button">
                  Retry {run.name}
                </button>
              </li>
            ))}
          </ul>
        </div>
      ) : null}

      {hasCharts ? (
        <div className="metric-chart-grid">
          {metricNames.map((metricName) => (
            <article className="metric-card" key={metricName}>
              <h2>{metricName}</h2>
              <ComparisonChart histories={histories} metricName={metricName} />
            </article>
          ))}
        </div>
      ) : null}

      {histories.length > 0 && pendingRuns.length === 0 && metricNames.length === 0 ? (
        <div className="state-panel">
          <h2>
            {metricsQueryMissing.length > 0
              ? "No metrics recorded for the runs that loaded"
              : "No metrics recorded for these runs"}
          </h2>
          <p className="muted">
            {metricsQueryMissing.length > 0
              ? "Metrics for the remaining selected runs could not be loaded."
              : "Metrics will appear after the runs report them."}
          </p>
        </div>
      ) : null}
    </section>
  );
}
