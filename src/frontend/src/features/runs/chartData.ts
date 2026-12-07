/**
 * Bounds the data sent to uPlot without trimming the query cache.
 *
 * Aligned columns share one x array. Downsampling therefore selects x-indices
 * and copies the same indices out of every series, keeping the table aligned.
 */

export type AlignedChartData = [number[], ...(number | null | undefined)[][]];

export const CHART_POINT_TARGET = 12_000;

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

  // Every bucket can contribute at most two indices per series. Budgeting the
  // bucket count against that keeps regular extrema near the target; global
  // endpoints, per-series endpoints, and null-gap markers are added afterwards.
  const indicesPerBucket = Math.max(1, series.length * 2);
  const bucketCount = Math.max(1, Math.floor(targetPoints / indicesPerBucket));
  const bucketSize = Math.ceil(pointCount / bucketCount);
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

  for (const column of series) {
    for (let index = 0; index < pointCount; index += 1) {
      if (column[index] !== null) continue;

      const gapStart = index;
      while (index + 1 < pointCount && column[index + 1] === null) index += 1;
      const gapEnd = index;

      // Keep the null run boundaries and the numeric points on either side so
      // uPlot still clips the line across the same gap after downsampling.
      keptIndices.add(gapStart);
      keptIndices.add(gapEnd);

      const before = findNearestNumericIndex(column, gapStart - 1, -1);
      if (before !== undefined) keptIndices.add(before);

      const after = findNearestNumericIndex(column, gapEnd + 1, 1);
      if (after !== undefined) keptIndices.add(after);
    }
  }

  const selectedIndices = [...keptIndices].sort((left, right) => left - right);

  return [
    selectedIndices.map((index) => xValues[index]),
    ...series.map((column) => selectedIndices.map((index) => column[index])),
  ];
}
