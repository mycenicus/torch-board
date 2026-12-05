import { useQueries, useQuery } from "@tanstack/react-query";
import { Link, useParams } from "@tanstack/react-router";
import { useState } from "react";
import { ApiError, parseUUID4 } from "../../api/client";
import { getExperiment, getRuns } from "../../api/experiments";
import { getRunMetrics } from "../../api/runs";
import { ComparisonChart } from "../runs/ComparisonChart";
import { getComparisonMetricNames, type RunMetricHistory } from "../runs/comparisonChartData";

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
  const selectedMetricsFailed = metricsQueries.some((query) => query.isError);
  const selectedMetricsPending = metricsQueries.some((query) => query.isPending);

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

      {selectedMetricsPending ? <p aria-live="polite">Loading selected run metrics…</p> : null}

      {selectedMetricsFailed ? (
        <div className="state-panel">
          <p role="alert">Could not load metrics for one or more selected runs.</p>
          {metricsQueries.map((query, index) =>
            query.isError ? (
              <button
                className="text-button"
                key={selectedRuns[index].id}
                onClick={() => void query.refetch()}
                type="button"
              >
                Retry {selectedRuns[index].name}
              </button>
            ) : null,
          )}
        </div>
      ) : null}

      {selectedIds.length > 0 && !selectedMetricsPending && !selectedMetricsFailed && histories.length > 0 ? (
        metricNames.length === 0 ? (
          <div className="state-panel">
            <h2>No metrics recorded for these runs</h2>
          </div>
        ) : (
          <div className="metric-chart-grid">
            {metricNames.map((metricName) => (
              <article className="metric-card" key={metricName}>
                <h2>{metricName}</h2>
                <ComparisonChart histories={histories} metricName={metricName} />
              </article>
            ))}
          </div>
        )
      ) : null}
    </section>
  );
}
