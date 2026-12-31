import { ApiError, assertUUID4, type UUID4 } from "./client";

type Method = "m4" | "minmax";
export interface ReducedWindow {
  series_ids: number[];
  start_step: number;
  end_step: number;
  snapshot_id?: number;
  resolution: Method;
  points_per_series: number;
}

export interface Anomaly {
  bucket: number;
  kind: 1 | 2 | 3;
  count: number;
  first_step: number;
  last_step: number;
}

export interface ReducedColumn {
  series_id: number;
  ids: number[];
  steps: Float64Array;
  values: Float64Array;
  break_before: boolean[];
  anomalies: Anomaly[];
}

export interface ReducedHistory {
  run_id: UUID4;
  resolution: Method;
  snapshot_id: number;
  start_step: number;
  end_step: number;
  bucket_width: number;
  series: ReducedColumn[];
}

const isLittleEndian = new Uint8Array(new Uint16Array([1]).buffer)[0] === 1;

function natural(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
}

function validAnomaly(record: unknown): record is Anomaly {
  if (!record || typeof record !== "object") return false;
  const a = record as Partial<Anomaly>;
  return (
    natural(a.bucket) &&
    (a.kind === 1 || a.kind === 2 || a.kind === 3) &&
    natural(a.count) &&
    a.count > 0 &&
    natural(a.first_step) &&
    natural(a.last_step) &&
    a.first_step <= a.last_step
  );
}

export function decodeHistory(buffer: ArrayBuffer): ReducedHistory {
  const header = new DataView(buffer);
  if (buffer.byteLength < 8 || header.getUint32(0) !== 0x54424831) {
    throw new TypeError("Invalid history header");
  }
  const size = header.getUint32(4, true);
  let offset = 8 + Math.ceil(size / 8) * 8;
  if (offset > buffer.byteLength) throw new RangeError("Truncated history header");
  const json = new TextDecoder("utf-8", { fatal: true }).decode(new Uint8Array(buffer, 8, size));
  const data = JSON.parse(json) as ReducedHistory;
  assertUUID4(data.run_id);
  if (
    !natural(data.snapshot_id) ||
    !natural(data.start_step) ||
    !natural(data.end_step) ||
    data.start_step > data.end_step ||
    !natural(data.bucket_width) ||
    data.bucket_width === 0 ||
    !["m4", "minmax"].includes(data.resolution) ||
    !Array.isArray(data.series) ||
    !data.series.length ||
    data.series.length > 32
  )
    throw new TypeError("Invalid history metadata");
  let total = 0;
  const seen = new Set<number>();
  for (const c of data.series) {
    if (
      !natural(c.series_id) ||
      !c.series_id ||
      seen.has(c.series_id) ||
      !Array.isArray(c.ids) ||
      !c.ids.every((id) => natural(id) && id > 0 && id <= data.snapshot_id) ||
      !Array.isArray(c.break_before) ||
      c.break_before.length !== c.ids.length ||
      !c.break_before.every((x) => typeof x === "boolean") ||
      !Array.isArray(c.anomalies) ||
      !c.anomalies.every(validAnomaly)
    ) {
      throw new TypeError("Invalid history columns");
    }
    seen.add(c.series_id);
    const n = c.ids.length;
    total += n;
    if (total > 32768 || n > 2048 || offset + 16 * n > buffer.byteLength)
      throw new RangeError("Invalid history length");
    if (!isLittleEndian) {
      for (let i = offset; i < offset + 16 * n; i += 8) new Uint8Array(buffer, i, 8).reverse();
    }
    c.steps = new Float64Array(buffer, offset, n);
    c.values = new Float64Array(buffer, offset + 8 * n, n);
    offset += 16 * n;
    let previous = -1;
    for (let i = 0; i < n; i++) {
      const step = c.steps[i];
      if (
        !natural(step) ||
        step <= previous ||
        step < data.start_step ||
        step > data.end_step ||
        !Number.isFinite(c.values[i])
      ) {
        throw new RangeError("Invalid history point");
      }
      previous = step;
    }
  }
  if (offset !== buffer.byteLength) throw new RangeError("Trailing history bytes");
  return data;
}

export async function getReducedHistory(
  runId: UUID4,
  body: ReducedWindow,
  signal?: AbortSignal,
): Promise<ReducedHistory> {
  assertUUID4(runId);
  const response = await fetch(`/api/v1/runs/${runId}/series/history?encoding=f64`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
    signal,
  });
  if (!response.ok) throw new ApiError(response.status);
  const result = decodeHistory(await response.arrayBuffer());
  if (
    result.run_id !== runId ||
    result.run_id.toLowerCase() !== runId.toLowerCase() ||
    result.resolution !== body.resolution ||
    result.start_step !== body.start_step ||
    result.end_step !== body.end_step ||
    (body.snapshot_id != null && result.snapshot_id !== body.snapshot_id) ||
    result.series.length !== body.series_ids.length ||
    result.series.some((s, i) => s.series_id !== body.series_ids[i] || s.steps.length > body.points_per_series)
  ) {
    throw new TypeError("History response does not match request");
  }
  return result;
}
