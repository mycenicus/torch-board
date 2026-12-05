import type { MetricFloat, Run } from "../../api/runs";

export interface RunMetricHistory {
  run: Run;
  metrics: MetricFloat[];
}

export type ComparsionChartData = [number[], ...(number | null)[][]];

export function getComparisonMetricNames(histories: RunMetricHistory[]): string[] {
  return [...new Set(histories.flatMap(({ metrics }) => metrics.map(({ name }) => name)))].sort();
}

export function toComparsionChartData(histories: RunMetricHistory[], metricName: string): ComparsionChartData {
  const pointsByRun = histories.map(({ metrics }) => {
    const pointsByStep = new Map<number, MetricFloat>();

    for (const point of metrics) {
      if (point.name !== metricName) continue;

      const current = pointsByStep.get(point.step);
      if (!current || point.id > current.id) {
        pointsByStep.set(point.step, point);
      }
    }

    return pointsByStep;
  });

  const steps = [...new Set(pointsByRun.flatMap((points) => [...points.keys()]))].sort((a, b) => a - b);
  return [steps, ...pointsByRun.map((points) => steps.map((step) => points.get(step)?.value ?? null))];
}
