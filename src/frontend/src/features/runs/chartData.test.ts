import { describe, expect, it } from "vitest";
import { type AlignedChartData, CHART_POINT_TARGET, downsampleChartData } from "./chartData";

describe("downsampleChartData", () => {
  it("returns aligned data unchanged when it is within the target", () => {
    const data: AlignedChartData = [
      [0, 1, 2],
      [1, 2, 3],
      [4, 5, 6],
    ];

    expect(downsampleChartData(data, 3)).toBe(data);
  });

  it("uses the 12,000-point default target for long histories", () => {
    const pointCount = CHART_POINT_TARGET + 500;
    const x = Array.from({ length: pointCount }, (_, index) => index);
    const values = Array.from({ length: pointCount }, (_, index) => Math.sin(index / 10));

    const [sampledX] = downsampleChartData([x, values]);

    expect(sampledX.length).toBeGreaterThan(0);
    expect(sampledX.length).toBeLessThanOrEqual(CHART_POINT_TARGET + 2);
  });

  it("retains narrow per-series spikes instead of averaging them away", () => {
    const pointCount = 10_000;
    const x = Array.from({ length: pointCount }, (_, index) => index * 10);
    const seriesA = Array.from({ length: pointCount }, () => 0.5);
    const seriesB = Array.from({ length: pointCount }, () => 1.5);

    seriesA[4_321] = 100;
    seriesB[7_654] = -100;

    const [sampledX, sampledA, sampledB] = downsampleChartData([x, seriesA, seriesB], 200);

    expect(sampledX).toContain(4_321 * 10);
    expect(sampledX).toContain(7_654 * 10);
    expect(sampledA[sampledX.indexOf(4_321 * 10)]).toBe(100);
    expect(sampledB[sampledX.indexOf(7_654 * 10)]).toBe(-100);
    expect(sampledX.length).toBeLessThanOrEqual(200);
  });

  it("retains each series' first and last numeric index", () => {
    const pointCount = 100_000;
    const x = Array.from({ length: pointCount }, (_, index) => index);
    const runA = Array.from({ length: pointCount }, () => 0.5);
    const runB: Array<number | null | undefined> = Array.from({ length: pointCount }, () => undefined);

    runB[50_000] = 2;
    runB[50_001] = 9;
    runB[50_002] = 1;
    runB[50_003] = 7;
    runB[50_004] = 4;

    const [sampledX, , sampledB] = downsampleChartData([x, runA, runB]);

    expect(sampledX).toContain(50_000);
    expect(sampledX).toContain(50_004);
    expect(sampledB[sampledX.indexOf(50_000)]).toBe(2);
    expect(sampledB[sampledX.indexOf(50_004)]).toBe(4);
  });

  it("bounds gap markers and their neighbors when gaps are dense", () => {
    const pairCount = 20_000;
    const pointCount = pairCount * 4;
    const x = Array.from({ length: pointCount }, (_, index) => index);
    const values: Array<number | null | undefined> = Array.from({ length: pointCount }, (_, index) => {
      const offset = index % 4;
      if (offset === 0) return 0.5;
      if (offset === 1) return 1.5;
      if (offset === 2) return null;
      return undefined;
    });

    const [sampledX, sampledValues] = downsampleChartData([x, values]);

    expect(sampledX.length).toBeLessThanOrEqual(CHART_POINT_TARGET);

    const nullIndex = sampledValues.indexOf(null);
    expect(nullIndex).toBeGreaterThan(0);
    expect(typeof sampledValues[nullIndex - 1]).toBe("number");
    expect(typeof sampledValues[nullIndex + 1]).toBe("number");
  });

  it("keeps null gap boundaries and the adjacent numeric points", () => {
    const pointCount = 1_000;
    const x = Array.from({ length: pointCount }, (_, index) => index);
    const values: Array<number | null | undefined> = Array.from({ length: pointCount }, () => 0.5);

    values[400] = null;
    values[401] = null;
    values[402] = null;

    const [sampledX, sampledValues] = downsampleChartData([x, values], 100);

    const gapStartIndex = sampledX.indexOf(400);
    const gapEndIndex = sampledX.indexOf(402);
    const beforeIndex = sampledX.indexOf(399);
    const afterIndex = sampledX.indexOf(403);

    expect(gapStartIndex).toBeGreaterThanOrEqual(0);
    expect(gapEndIndex).toBeGreaterThanOrEqual(0);
    expect(beforeIndex).toBeGreaterThanOrEqual(0);
    expect(afterIndex).toBeGreaterThanOrEqual(0);
    expect(sampledValues[gapStartIndex]).toBeNull();
    expect(sampledValues[gapEndIndex]).toBeNull();
    expect(sampledValues[beforeIndex]).toBe(0.5);
    expect(sampledValues[afterIndex]).toBe(0.5);
  });

  it("does not treat undefined alignment holes as null gaps", () => {
    const pointCount = 1_000;
    const x = Array.from({ length: pointCount }, (_, index) => index);
    const values: Array<number | null | undefined> = Array.from({ length: pointCount }, () => 0.5);

    values[500] = undefined;

    const [sampledX] = downsampleChartData([x, values], 100);

    expect(sampledX).not.toContain(500);
  });

  it("rejects an invalid target", () => {
    expect(() => downsampleChartData([[], []], 0)).toThrow(RangeError);
    expect(() => downsampleChartData([[], []], 1.5)).toThrow(RangeError);
  });
});
