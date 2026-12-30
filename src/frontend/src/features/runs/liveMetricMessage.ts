import type { MetricFloat } from "../../api/runs";

export const MAX_LIVE_POINTS = 256;

export type LiveMessage =
  | { kind: "batch"; metrics: MetricFloat[]; last: boolean; throughId: number }
  | { kind: "ignore" }
  | { kind: "recover" };

function isPoint(value: unknown, run_id: string): value is MetricFloat {
  if (!value || typeof value !== "object") return false;
  const p = value as Partial<MetricFloat>;

  return (
    typeof p.id === "number" &&
    Number.isSafeInteger(p.id) &&
    p.id > 0 &&
    p.run_id === run_id &&
    typeof p.name === "string" &&
    p.name.length > 0 &&
    typeof p.step === "number" &&
    Number.isSafeInteger(p.step) &&
    p.step >= 0 &&
    typeof p.recorded_at === "string" &&
    (p.value === null
      ? p.nonfinite === 1 || p.nonfinite === 2 || p.nonfinite === 3
      : typeof p.value === "number" && Number.isFinite(p.value) && (p.nonfinite === undefined || p.nonfinite === 0))
  );
}

export function parseLiveMessage(raw: string, run_id: string): LiveMessage {
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    return { kind: "recover" };
  }

  if (!parsed || typeof parsed !== "object") return { kind: "ignore" };
  const message = parsed as Record<string, unknown>;

  if (message.type !== "metric_batch") return { kind: "ignore" };

  const points: unknown = message.metrics;
  if (
    message.run_id !== run_id ||
    typeof message.last !== "boolean" ||
    !Array.isArray(points) ||
    points.length === 0 ||
    points.length > MAX_LIVE_POINTS
  ) {
    return { kind: "recover" };
  }

  const metrics: MetricFloat[] = [];
  let previous = 0;
  for (const point of points) {
    if (!isPoint(point, run_id) || point.id <= previous) {
      return { kind: "recover" };
    }
    metrics.push(point);
    previous = point.id;
  }

  if (message.through_id !== previous) return { kind: "recover" };
  return {
    kind: "batch",
    metrics,
    last: message.last,
    throughId: previous,
  };
}
