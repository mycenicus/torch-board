/**
 * Bounds the data sent to uPlot without trimming the query cache.
 *
 * Aligned columns share one x array. Downsampling therefore selects x-indices
 * and copies the same indices out of every series, keeping the table aligned.
 */

export type AlignedChartData = [number[], ...(number | null | undefined)[][]];

export const CHART_POINT_TARGET = 12_000;

// Gap markers share the target with bucket extrema. Reserve at most half of
// the remaining budget for them; when there are more gaps than that, keep an
// evenly spaced subset of complete gap groups.
const GAP_BUDGET_SHARE = 0.5;

function findNearestNumericIndex(
  column: readonly (number | null | undefined)[],
  start: number,
  step: -1 | 1,
): number | undefined {
  for (let index = start; index >= 0 && index < column.length; index += step) {
    if (typeof column[index] === "number") return index;
  }

  return undefined;
}

function collectGapGroups(series: readonly (number | null | undefined)[][], pointCount: number): number[][] {
  const groups: number[][] = [];

  for (const column of series) {
    for (let index = 0; index < pointCount; index += 1) {
      if (column[index] !== null) continue;

      const gapStart = index;
      while (index + 1 < pointCount && column[index + 1] === null) index += 1;
      const gapEnd = index;

      // Keep the null run boundaries and the numeric points on either side so
      // uPlot still clips the line across the same gap after downsampling.
      const group = new Set<number>([gapStart, gapEnd]);

      const before = findNearestNumericIndex(column, gapStart - 1, -1);
      if (before !== undefined) group.add(before);

      const after = findNearestNumericIndex(column, gapEnd + 1, 1);
      if (after !== undefined) group.add(after);

      groups.push([...group]);
    }
  }

  return groups;
}

function selectBoundedGapIndices(
  groups: readonly number[][],
  budget: number,
  alreadyKept: ReadonlySet<number>,
): Set<number> {
  const selected = new Set<number>();
  if (budget <= 0 || groups.length === 0) return selected;

  const allIndices = new Set<number>();
  for (const group of groups) {
    for (const index of group) allIndices.add(index);
  }

  const averageGroupSize = Math.max(1, Math.ceil(allIndices.size / groups.length));
  const maxGroups = Math.max(1, Math.floor(budget / averageGroupSize));
  const stride = Math.max(1, Math.ceil(groups.length / maxGroups));

  let used = 0;

  for (let groupIndex = 0; groupIndex < groups.length; groupIndex += stride) {
    const additions = groups[groupIndex].filter((index) => !alreadyKept.has(index) && !selected.has(index));

    if (additions.length === 0) continue;
    if (used + additions.length > budget) continue;

    for (const index of additions) selected.add(index);
    used += additions.length;
  }

  return selected;
}

export function downsampleChartData(
  data: AlignedChartData,
  targetPoints: number = CHART_POINT_TARGET,
): AlignedChartData {
  if (!Number.isSafeInteger(targetPoints) || targetPoints < 1) {
    throw new RangeError("The chart point target must be a positive safe integer.");
  }

  const [xValues, ...series] = data;
  const pointCount = xValues.length;

  if (pointCount <= targetPoints) return data;

  const keptIndices = new Set<number>([0, pointCount - 1]);

  // The shared endpoints preserve the domain. Each series also needs its own
  // first and last recorded value; otherwise a run covering only a narrow part
  // of the domain can be truncated to the bucket extrema in that range.
  for (const column of series) {
    const firstNumericIndex = findNearestNumericIndex(column, 0, 1);
    if (firstNumericIndex !== undefined) keptIndices.add(firstNumericIndex);

    const lastNumericIndex = findNearestNumericIndex(column, pointCount - 1, -1);
    if (lastNumericIndex !== undefined) keptIndices.add(lastNumericIndex);
  }

  // Gap markers and their adjacent numeric points are part of the output
  // budget. If every gap cannot fit, keep complete gap groups at a regular
  // stride so the fallback is bounded and still spread across the domain.
  // Gaps outside the retained subset are bridged in the chart; the query cache
  // still contains the full aligned history.
  const gapGroups = collectGapGroups(series, pointCount);
  const allGapIndices = new Set<number>();
  for (const group of gapGroups) {
    for (const index of group) allGapIndices.add(index);
  }

  let extraGapIndices = 0;
  for (const index of allGapIndices) {
    if (!keptIndices.has(index)) extraGapIndices += 1;
  }

  const remainingBudget = Math.max(0, targetPoints - keptIndices.size);
  const gapBudget = Math.min(extraGapIndices, Math.floor(remainingBudget * GAP_BUDGET_SHARE));
  const gapIndices =
    extraGapIndices <= gapBudget ? allGapIndices : selectBoundedGapIndices(gapGroups, gapBudget, keptIndices);

  for (const index of gapIndices) keptIndices.add(index);

  // Every bucket can contribute at most two indices per series. Spend only the
  // budget left after endpoints and gap groups so the final table stays capped.
  const extremaBudget = Math.max(0, targetPoints - keptIndices.size);
  const indicesPerBucket = Math.max(1, series.length * 2);
  const bucketCount = Math.floor(extremaBudget / indicesPerBucket);

  if (bucketCount > 0) {
    const bucketSize = Math.ceil(pointCount / bucketCount);

    for (let bucketStart = 0; bucketStart < pointCount; bucketStart += bucketSize) {
      const bucketEnd = Math.min(bucketStart + bucketSize, pointCount);

      for (const column of series) {
        let minIndex = -1;
        let maxIndex = -1;
        let minValue = Number.POSITIVE_INFINITY;
        let maxValue = Number.NEGATIVE_INFINITY;

        for (let index = bucketStart; index < bucketEnd; index += 1) {
          const value = column[index];
          if (value === null || value === undefined) continue;

          if (value < minValue) {
            minValue = value;
            minIndex = index;
          }

          if (value > maxValue) {
            maxValue = value;
            maxIndex = index;
          }
        }

        if (minIndex !== -1) keptIndices.add(minIndex);
        if (maxIndex !== -1) keptIndices.add(maxIndex);
      }
    }
  }

  const selectedIndices = [...keptIndices].sort((left, right) => left - right);

  return [
    selectedIndices.map((index) => xValues[index]),
    ...series.map((column) => selectedIndices.map((index) => column[index])),
  ];
}
