import { useEffect, useMemo, useRef } from "react";
import uPlot from "uplot";
import { type RunMetricHistory, toComparsionChartData } from "./comparsionChartData";

interface ComparisonChartProps {
  metricName: string;
  histories: RunMetricHistory[];
}

const CHART_HEIGHT = 300;
const SERIES_COLORS = ["#2563eb", "#dc6803", "#039855", "#7a5af8", "#db2777", "#0891b2"];

export function ComparisonChart({ metricName, histories }: ComparisonChartProps) {
  const rootRef = useRef<HTMLDivElement>(null);
  const chartRef = useRef<uPlot | null>(null);
  const data = useMemo(() => toComparsionChartData(histories, metricName), [histories, metricName]);
  const dataRef = useRef(data);

  useEffect(() => {
    dataRef.current = data;
  }, [data]);

  const runs = useMemo(() => histories.map(({ run }) => run), [histories]);

  useEffect(() => {
    const root = rootRef.current;
    if (!root) return;

    const series: uPlot.Series[] = [
      {},
      ...runs.map((run, index) => ({
        label: `${run.name} (${run.id.slice(0, 8)})`,
        stroke: SERIES_COLORS[index % SERIES_COLORS.length],
        width: 2,
        spanGaps: false,
      })),
    ];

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
  }, [metricName, runs]);

  useEffect(() => {
    chartRef.current?.setData(data);
  }, [data]);

  return <div aria-label={`${metricName} comparsion chart`} className="metric-chart" ref={rootRef} />;
}
