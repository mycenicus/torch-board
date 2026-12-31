import { describe, expect, it, vi } from "vitest";
import { parseUUID4 } from "./client";
import { decodeHistory, getReducedHistory } from "./history";

const run = parseUUID4("12345678-1234-4234-8234-1234567890ab");

function fixture() {
  const header = new TextEncoder().encode(
    JSON.stringify({
      run_id: run,
      snapshot_id: 12,
      resolution: "m4",
      start_step: 0,
      end_step: 20,
      bucket_width: 21,
      series: [
        { series_id: 2, ids: [], break_before: [], anomalies: [] },
        {
          series_id: 1,
          ids: [4, 12],
          break_before: [false, true],
          anomalies: [{ kind: 1, bucket: 0, count: 1, first_step: 5, last_step: 5 }],
        },
      ],
    }),
  );
  const offset = 8 + Math.ceil(header.length / 8) * 8;
  const buf = new ArrayBuffer(offset + 32);
  const view = new DataView(buf);
  view.setUint32(0, 0x54424831);
  view.setUint32(4, header.length, true);
  new Uint8Array(buf, 8).set(header);
  [0, 10, -1.25, 4.5].forEach((x, i) => view.setFloat64(offset + 8 * i, x, true));
  return buf;
}

describe("binary metric history", () => {
  it("shares the response buffer, retaining original observations and gaps", () => {
    const buf = fixture();
    const [a, b] = decodeHistory(buf).series;
    expect(a.steps.length).toBe(0);
    expect(b.steps.buffer).toBe(buf);
    expect(b.values.buffer).toBe(buf);
    expect(Array.from(b.steps)).toEqual([0, 10]);
    expect(Array.from(b.values)).toEqual([-1.25, 4.5]);
    expect(b.break_before).toEqual([false, true]);
    expect(b.anomalies[0].first_step).toBe(5);
  });
  it("rejects invalid frames, unordered steps and truncated columns", () => {
    const b = fixture();
    for (const buf of [b.slice(0, 7), b.slice(0, -1), new ArrayBuffer(80), b.slice(0, 12)])
      expect(() => decodeHistory(buf)).toThrow();
    new DataView(b).setFloat64(b.byteLength - 24, 0, true);
    expect(() => decodeHistory(b)).toThrow();
  });
  it("checks the series order and pinned snapshot", async () => {
    const fetch = vi.fn(async () => new Response(fixture()));
    vi.stubGlobal("fetch", fetch);
    try {
      const req = {
        series_ids: [2, 1],
        start_step: 0,
        end_step: 20,
        resolution: "m4" as const,
        points_per_series: 4,
        snapshot_id: 12,
      };
      expect((await getReducedHistory(run, req)).series).toHaveLength(2);
      await expect(getReducedHistory(run, { ...req, snapshot_id: 5 })).rejects.toThrow();
      await expect(getReducedHistory(run, { ...req, series_ids: [1, 2] })).rejects.toThrow();
    } finally {
      vi.unstubAllGlobals();
    }
  });
});
