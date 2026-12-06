import { useEffect, useMemo, useRef } from "react";
import uPlot from "uplot";
import { type AlignedChartData, downsampleChartData } from "./chartData";
import { type RunMetricHistory, toComparisonChartData } from "./comparisonChartData";

interface ComparisonChartProps {
  metricName: string;
  histories: RunMetricHistory[];
}

const CHART_HEIGHT = 300;
const SERIES_COLORS = ["#2563eb", "#dc6803", "#039855", "#7a5af8", "#db2777", "#0891b2"];

function isSameChartData(left: AlignedChartData, right: AlignedChartData): boolean {
  if (left.length !== right.length) return false;

  for (let column = 0; column < left.length; column += 1) {
    const leftColumn = left[column];
    const rightColumn = right[column];

    if (leftColumn.length !== rightColumn.length) return false;

    for (let index = 0; index < leftColumn.length; index += 1) {
      if (leftColumn[index] !== rightColumn[index]) return false;
    }
  }

  return true;
}

export function ComparisonChart({ metricName, histories }: ComparisonChartProps) {
  const rootRef = useRef<HTMLDivElement>(null);
  const chartRef = useRef<uPlot | null>(null);
  const fullData = useMemo(() => toComparisonChartData(histories, metricName), [histories, metricName]);
  const chartData = useMemo(() => downsampleChartData(fullData), [fullData]);
  const dataRef = useRef(chartData);
  const previousDataRef = useRef(chartData);

  useEffect(() => {
    dataRef.current = chartData;
  }, [chartData]);

  const seriesIdentity = JSON.stringify(histories.map(({ run }) => [run.id, run.name]));
  const series = useMemo<uPlot.Series[]>(
    () => [
      {},
      ...(JSON.parse(seriesIdentity) as [string, string][]).map(([runId, runName], index) => ({
        label: `${runName} (${runId.slice(0, 8)})`,
        stroke: SERIES_COLORS[index % SERIES_COLORS.length],
        width: 2,
        // `undefined` alignment holes are bridged by uPlot; `null` real gaps
        // must still be clipped, so this stays false.
        spanGaps: false,
      })),
    ],
    [seriesIdentity],
  );

  useEffect(() => {
    const root = rootRef.current;
    if (!root) return;

    const resizeObserver = new ResizeObserver(([entry]) => {
      if (!entry) return;
      const width = Math.floor(entry.contentRect.width);

      if (width <= 0) return;

      if (!chartRef.current) {
        chartRef.current = new uPlot(
          {
            mode: 1,
            width,
            height: CHART_HEIGHT,
            scales: { x: { time: false } },
            series,
            axes: [{ label: "Training step" }, { label: metricName }],
          },
          dataRef.current,
          root,
        );
      } else {
        chartRef.current.setSize({ width, height: CHART_HEIGHT });
      }
    });

    resizeObserver.observe(root);

    return () => {
      resizeObserver.disconnect();
      chartRef.current?.destroy();
      chartRef.current = null;
    };
  }, [metricName, series]);

  useEffect(() => {
    // The page creates a new histories array on every render, so `chartData` is
    // a new array even when nothing changed. Calling setData would reset uPlot's
    // scales (and the user's zoom); skip content-equal updates.
    if (isSameChartData(previousDataRef.current, chartData)) return;

    previousDataRef.current = chartData;
    chartRef.current?.setData(chartData);
  }, [chartData]);

  return <div aria-label={`${metricName} comparison chart`} className="metric-chart" ref={rootRef} />;
}
