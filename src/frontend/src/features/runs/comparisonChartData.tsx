import type { MetricFloat, Run } from "../../api/runs";

export interface RunMetricHistory {
  run: Run;
  metrics: MetricFloat[];
}

/**
 * One value aligned to the shared step axis.
 *
 * - number: this run recorded a value at this step
 * - null: a genuine gap inside this run's recorded range
 * - undefined: an alignment hole; another run recorded this step, this one did not
 *
 * uPlot 1.6.x breaks the line on `null` but skips `undefined` without breaking.
 * Keeping the two distinct preserves continuity without hiding real gaps.
 */
export type ComparisonChartValue = number | null | undefined;

export type ComparsionChartData = [number[], ...ComparisonChartValue[][]];

const GAP_INTERVAL_FACTOR = 2;

interface MetricGap {
  leftStep: number;
  rightStep: number;
  breakStep: number;
}

interface RunAlignment {
  points: MetricFloat[];
  gaps: MetricGap[];
}

export function getComparisonMetricNames(histories: RunMetricHistory[]): string[] {
  return [...new Set(histories.flatMap(({ metrics }) => metrics.map(({ name }) => name)))].sort();
}

function getPointsForMetric(metrics: MetricFloat[], metricName: string): MetricFloat[] {
  const pointsByStep = new Map<number, MetricFloat>();

  for (const point of metrics) {
    if (point.name !== metricName) continue;

    const current = pointsByStep.get(point.step);
    if (!current || point.id > current.id) {
      pointsByStep.set(point.step, point);
    }
  }

  return [...pointsByStep.values()].toSorted((left, right) => left.step - right.step);
}

function getNominalStepInterval(points: MetricFloat[]): number | undefined {
  let shortestInterval: number | undefined;

  for (let index = 1; index < points.length; index += 1) {
    const interval = points[index].step - points[index - 1].step;
    if (shortestInterval === undefined || interval < shortestInterval) shortestInterval = interval;
  }

  return shortestInterval;
}

function getRunAlignment(points: MetricFloat[]): RunAlignment {
  const nominalInterval = getNominalStepInterval(points);
  const gaps: MetricGap[] = [];

  // The API exposes only the steps a run actually logged; it has no explicit
  // cadence or gap marker. Use the shortest observed interval as the cadence
  // estimate and treat an interval more than twice that as a real gap.
  if (nominalInterval !== undefined) {
    for (let index = 1; index < points.length; index += 1) {
      const leftStep = points[index - 1].step;
      const rightStep = points[index].step;

      if (rightStep - leftStep > nominalInterval * GAP_INTERVAL_FACTOR) {
        gaps.push({ leftStep, rightStep, breakStep: leftStep + nominalInterval });
      }
    }
  }

  return { points, gaps };
}

function hasStepStrictlyBetween(sortedSteps: number[], leftStep: number, rightStep: number): boolean {
  let low = 0;
  let high = sortedSteps.length;

  while (low < high) {
    const middle = Math.floor((low + high) / 2);

    if (sortedSteps[middle] <= leftStep) low = middle + 1;
    else high = middle;
  }

  return low < sortedSteps.length && sortedSteps[low] < rightStep;
}

function alignRun(run: RunAlignment, steps: number[]): ComparisonChartValue[] {
  const valueByStep = new Map(run.points.map((point) => [point.step, point.value]));
  let gapIndex = 0;

  return steps.map((step) => {
    const value = valueByStep.get(step);
    if (value !== undefined) return value;

    while (gapIndex < run.gaps.length && step >= run.gaps[gapIndex].rightStep) {
      gapIndex += 1;
    }

    const gap = run.gaps[gapIndex];

    return gap !== undefined && step > gap.leftStep && step < gap.rightStep ? null : undefined;
  });
}

export function toComparisonChartData(histories: RunMetricHistory[], metricName: string): ComparsionChartData {
  const alignments = histories.map(({ metrics }) => getRunAlignment(getPointsForMetric(metrics, metricName)));
  const recordedSteps = [...new Set(alignments.flatMap(({ points }) => points.map(({ step }) => step)))].sort(
    (left, right) => left - right,
  );
  const steps = new Set(recordedSteps);

  for (const { gaps } of alignments) {
    for (const gap of gaps) {
      // uPlot can clip a line only at a data index. If no selected run recorded
      // a step inside this gap, add the first expected-but-missing step as a
      // break marker; other runs will treat it as an alignment hole.
      if (!hasStepStrictlyBetween(recordedSteps, gap.leftStep, gap.rightStep)) {
        steps.add(gap.breakStep);
      }
    }
  }

  const alignedSteps = [...steps].sort((left, right) => left - right);

  return [alignedSteps, ...alignments.map((run) => alignRun(run, alignedSteps))];
}
