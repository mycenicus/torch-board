import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, renderHook, waitFor } from "@testing-library/react";
import type { PropsWithChildren } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { parseUUID4 } from "../../api/client";
import type { MetricFloat } from "../../api/runs";
import * as runsApi from "../../api/runs";
import { MockWebSocket } from "../../test/MockWebSocket";
import { LIVE_METRIC_BATCH_MS, useLiveRunMetrics } from "./useLiveRunMetricHook";

const runId = parseUUID4("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
const metricsKey = ["runs", runId, "metrics"] as const;

function metric(id: number, step = id, value = id / 10): MetricFloat {
  return {
    id,
    run_id: runId,
    name: "loss",
    value,
    step,
    recorded_at: "2026-11-29T12:00:00Z",
  };
}

function frame(points: MetricFloat[], last: boolean): string {
  return JSON.stringify({
    type: "metric_batch",
    run_id: runId,
    metrics: points,
    through_id: points.at(-1)?.id,
    last,
  });
}

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((resolvePromise) => {
    resolve = resolvePromise;
  });
  return { promise, resolve };
}

async function flushMicrotasks(): Promise<void> {
  await act(async () => {
    for (let index = 0; index < 10; index += 1) {
      await Promise.resolve();
    }
  });
}

function renderLiveHook() {
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  });
  const wrapper = ({ children }: PropsWithChildren) => (
    <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
  );
  const hook = renderHook(() => useLiveRunMetrics(runId, true), { wrapper });

  return { ...hook, queryClient };
}

function setDocumentVisibility(value: DocumentVisibilityState) {
  Object.defineProperty(document, "visibilityState", { configurable: true, value });
  act(() => {
    document.dispatchEvent(new Event("visibilitychange"));
  });
}

beforeEach(() => {
  MockWebSocket.instances = [];
  vi.stubGlobal("WebSocket", MockWebSocket);
  vi.spyOn(runsApi, "getRunMetricsAfter").mockResolvedValue([]);
  Object.defineProperty(document, "visibilityState", { configurable: true, value: "visible" });
});

afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
  Object.defineProperty(document, "visibilityState", { configurable: true, value: "visible" });
});

describe("useLiveRunMetrics", () => {
  it("adds a valid metric to the query cache and deduplicates repeated IDs", async () => {
    const { queryClient, result } = renderLiveHook();
    const socket = MockWebSocket.instances[0];
    const update = metric(1, 1, 0.25);

    await act(async () => {
      socket.open();
      await Promise.resolve();
    });

    await waitFor(() => expect(result.current).toBe("live"));
    const setQueryData = vi.spyOn(queryClient, "setQueryData");

    act(() => {
      socket.sendMessage(frame([update], false));
      socket.sendMessage(frame([update], false));
    });

    await waitFor(() => expect(queryClient.getQueryData(metricsKey)).toEqual([update]));
    expect(setQueryData).toHaveBeenCalledTimes(1);
  });

  it("coalesces rapid live updates into one cache write", async () => {
    const { queryClient, result } = renderLiveHook();
    const socket = MockWebSocket.instances[0];

    act(() => socket.open());
    await waitFor(() => expect(result.current).toBe("live"));
    const setQueryData = vi.spyOn(queryClient, "setQueryData");

    act(() => {
      socket.sendMessage(frame([metric(1, 1, 0.1)], false));
      socket.sendMessage(frame([metric(2, 2, 0.2)], false));
    });

    expect(queryClient.getQueryData(metricsKey)).toBeUndefined();
    await waitFor(() => expect(queryClient.getQueryData(metricsKey)).toHaveLength(2));
    expect(setQueryData).toHaveBeenCalledTimes(1);
  });

  it("pauses a hidden tab and recovers metrics missed while it was hidden", async () => {
    const recovery = vi.mocked(runsApi.getRunMetricsAfter);
    recovery
      .mockReset()
      .mockResolvedValueOnce([])
      .mockResolvedValueOnce([metric(2, 2, 0.2)]);

    const { queryClient, result } = renderLiveHook();
    const firstSocket = MockWebSocket.instances[0];

    act(() => firstSocket.open());
    await waitFor(() => expect(result.current).toBe("live"));

    act(() => firstSocket.sendMessage(frame([metric(1, 1, 0.1)], false)));
    await waitFor(() => expect(queryClient.getQueryData(metricsKey)).toEqual([metric(1, 1, 0.1)]));

    // Queue another record and hide before its batch timer fires. Keep the
    // document hidden through the batch deadline so the pending timer is
    // provably canceled rather than merely delayed until after recovery.
    vi.useFakeTimers();
    act(() => firstSocket.sendMessage(frame([metric(2, 2, 0.2)], false)));
    setDocumentVisibility("hidden");

    expect(firstSocket.closeCalls).toBe(0);
    expect(MockWebSocket.instances).toHaveLength(1);
    expect(queryClient.getQueryData(metricsKey)).toEqual([metric(1, 1, 0.1)]);

    await act(async () => {
      await vi.advanceTimersByTimeAsync(LIVE_METRIC_BATCH_MS);
    });
    expect(queryClient.getQueryData(metricsKey)).toEqual([metric(1, 1, 0.1)]);
    vi.useRealTimers();

    setDocumentVisibility("visible");

    await waitFor(() => expect(recovery).toHaveBeenCalledTimes(2));
    expect(recovery).toHaveBeenLastCalledWith(runId, 1, expect.any(AbortSignal));
    await waitFor(() => expect(queryClient.getQueryData(metricsKey)).toEqual([metric(1, 1, 0.1), metric(2, 2, 0.2)]));
  });

  it("accepts encoded metric gaps and ignores unrelated events", async () => {
    const { queryClient, result } = renderLiveHook();
    const socket = MockWebSocket.instances[0];

    act(() => socket.open());
    await waitFor(() => expect(result.current).toBe("live"));

    const gap: MetricFloat = { ...metric(5), value: null, nonfinite: 1 };

    act(() => {
      socket.sendMessage(JSON.stringify({ type: "run_status_update" }));
      socket.sendMessage(frame([gap], true));
    });

    await waitFor(() => expect(queryClient.getQueryData(metricsKey)).toEqual([gap]));
  });

  it("pages recovery, merges each page and buffer once, and resumes from the highest merged ID", async () => {
    vi.spyOn(Math, "random").mockReturnValue(0);
    const fullPage = Array.from({ length: runsApi.LIVE_METRIC_PAGE_SIZE }, (_, index) => metric(index + 1));
    const nextPage = deferred<MetricFloat[]>();
    const recovery = vi.mocked(runsApi.getRunMetricsAfter);
    recovery.mockReset().mockResolvedValueOnce(fullPage).mockReturnValueOnce(nextPage.promise).mockResolvedValue([]);

    const { queryClient } = renderLiveHook();
    const setQueryData = vi.spyOn(queryClient, "setQueryData");
    const firstSocket = MockWebSocket.instances[0];

    act(() => firstSocket.open());
    await waitFor(() => expect(recovery).toHaveBeenCalledTimes(2));

    const bufferedHigh = metric(701, 701);
    const bufferedLow = metric(700, 700);
    act(() => {
      firstSocket.sendMessage(frame([bufferedHigh], false));
      firstSocket.sendMessage(frame([bufferedLow], false));
    });

    await act(async () => {
      nextPage.resolve([metric(501)]);
      await nextPage.promise;
    });

    await waitFor(() => expect(queryClient.getQueryData<MetricFloat[]>(metricsKey)).toHaveLength(503));
    expect(recovery).toHaveBeenNthCalledWith(1, runId, 0, expect.any(AbortSignal));
    expect(recovery).toHaveBeenNthCalledWith(2, runId, 500, expect.any(AbortSignal));
    expect(setQueryData).toHaveBeenCalledTimes(3);

    const cached = queryClient.getQueryData<MetricFloat[]>(metricsKey) ?? [];
    expect(cached.at(-1)?.id).toBe(701);

    vi.useFakeTimers();
    act(() => firstSocket.serverClose());
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1_000);
    });

    const reconnectedSocket = MockWebSocket.instances[1];
    expect(reconnectedSocket).toBeDefined();
    act(() => reconnectedSocket.open());
    await flushMicrotasks();

    expect(recovery).toHaveBeenNthCalledWith(3, runId, 701, expect.any(AbortSignal));
  });

  it("deduplicates records received both during HTTP recovery and over WebSocket", async () => {
    const recoveryPage = deferred<MetricFloat[]>();
    vi.mocked(runsApi.getRunMetricsAfter).mockReturnValueOnce(recoveryPage.promise);
    const { queryClient } = renderLiveHook();
    const socket = MockWebSocket.instances[0];
    const liveRecord = metric(12, 12, 0.75);

    act(() => socket.open());
    await waitFor(() => expect(runsApi.getRunMetricsAfter).toHaveBeenCalledTimes(1));
    act(() => socket.sendMessage(frame([liveRecord], false)));

    await act(async () => {
      recoveryPage.resolve([metric(12, 12, 0.5)]);
      await recoveryPage.promise;
    });

    await waitFor(() => expect(queryClient.getQueryData(metricsKey)).toEqual([liveRecord]));
  });

  it("closes and reconnects after recovery fails, continuing from the last recovered ID", async () => {
    vi.useFakeTimers();
    vi.spyOn(Math, "random").mockReturnValue(0);
    const fullPage = Array.from({ length: runsApi.LIVE_METRIC_PAGE_SIZE }, (_, index) => metric(index + 1));
    const recovery = vi.mocked(runsApi.getRunMetricsAfter);
    recovery
      .mockReset()
      .mockResolvedValueOnce(fullPage)
      .mockRejectedValueOnce(new Error("history request failed"))
      .mockResolvedValueOnce([]);

    const { result } = renderLiveHook();
    const firstSocket = MockWebSocket.instances[0];

    act(() => firstSocket.open());
    await flushMicrotasks();

    expect(firstSocket.closeCalls).toBe(1);
    expect(result.current).toBe("reconnecting");
    expect(recovery).toHaveBeenNthCalledWith(1, runId, 0, expect.any(AbortSignal));
    expect(recovery).toHaveBeenNthCalledWith(2, runId, 500, expect.any(AbortSignal));

    await act(async () => {
      await vi.advanceTimersByTimeAsync(1_000);
    });

    const secondSocket = MockWebSocket.instances[1];
    act(() => secondSocket.open());
    await flushMicrotasks();

    expect(recovery).toHaveBeenNthCalledWith(3, runId, 500, expect.any(AbortSignal));
  });

  it("closes the socket and aborts active recovery on unmount", async () => {
    let requestSignal: AbortSignal | undefined;
    vi.mocked(runsApi.getRunMetricsAfter).mockImplementation((_runId, _afterId, signal) => {
      requestSignal = signal;
      return new Promise<MetricFloat[]>(() => undefined);
    });
    const { unmount } = renderLiveHook();
    const socket = MockWebSocket.instances[0];

    act(() => socket.open());
    await waitFor(() => expect(runsApi.getRunMetricsAfter).toHaveBeenCalledTimes(1));

    unmount();

    expect(socket.closeCalls).toBe(1);
    expect(requestSignal?.aborted).toBe(true);
  });

  it("cancels a scheduled reconnect timer on unmount", async () => {
    vi.spyOn(Math, "random").mockReturnValue(0);
    const { result, unmount } = renderLiveHook();
    const socket = MockWebSocket.instances[0];

    act(() => socket.open());
    await waitFor(() => expect(result.current).toBe("live"));

    vi.useFakeTimers();
    act(() => socket.serverClose());
    unmount();

    await act(async () => {
      await vi.advanceTimersByTimeAsync(2_000);
    });

    expect(MockWebSocket.instances).toHaveLength(1);
  });

  it.each([768, 4096])("merges %i observations immediately on the final chunk", async (count) => {
    const { queryClient, result } = renderLiveHook();
    const socket = MockWebSocket.instances[0];

    expect(new URL(socket.url).searchParams.get("batch")).toBe("1");
    act(() => socket.open());
    await waitFor(() => expect(result.current).toBe("live"));

    const points = Array.from({ length: count }, (_, i) => metric(i + 1, 42));
    const setData = vi.spyOn(queryClient, "setQueryData");
    vi.useFakeTimers();

    act(() => {
      for (let i = 0; i < count - 256; i += 256) {
        socket.sendMessage(frame(points.slice(i, i + 256), false));
      }
    });
    expect(setData).not.toHaveBeenCalled();

    act(() => socket.sendMessage(frame(points.slice(-256), true)));
    expect(setData).toHaveBeenCalledTimes(1);
    expect(queryClient.getQueryData(metricsKey)).toHaveLength(count);

    act(() => vi.advanceTimersByTime(LIVE_METRIC_BATCH_MS));
    expect(setData).toHaveBeenCalledTimes(1);
  });

  it("batches rapid final frames and flushes immediately again after an idle interval", async () => {
    const { queryClient, result } = renderLiveHook();
    const socket = MockWebSocket.instances[0];
    act(() => socket.open());
    await waitFor(() => expect(result.current).toBe("live"));
    vi.useFakeTimers();
    const setData = vi.spyOn(queryClient, "setQueryData");

    act(() => socket.sendMessage(frame([metric(1)], true)));
    expect(queryClient.getQueryData(metricsKey)).toEqual([metric(1)]);
    act(() => {
      socket.sendMessage(frame([metric(2)], true));
      vi.advanceTimersByTime(LIVE_METRIC_BATCH_MS - 1);
      socket.sendMessage(frame([metric(3)], true));
    });
    expect(setData).toHaveBeenCalledTimes(1);

    act(() => vi.advanceTimersByTime(1));
    expect(setData).toHaveBeenCalledTimes(2);
    expect(queryClient.getQueryData(metricsKey)).toEqual([metric(1), metric(2), metric(3)]);

    act(() => vi.advanceTimersByTime(LIVE_METRIC_BATCH_MS));
    act(() => socket.sendMessage(frame([metric(4)], true)));
    expect(setData).toHaveBeenCalledTimes(3);
    expect(queryClient.getQueryData(metricsKey)).toHaveLength(4);
  });

  it("flushes a committed prefix and throttles the delayed final frame", async () => {
    const { queryClient, result } = renderLiveHook();
    const socket = MockWebSocket.instances[0];

    act(() => socket.open());
    await waitFor(() => expect(result.current).toBe("live"));
    vi.useFakeTimers();

    act(() => socket.sendMessage(frame([metric(2)], false)));
    act(() => vi.advanceTimersByTime(LIVE_METRIC_BATCH_MS));
    expect(queryClient.getQueryData(metricsKey)).toEqual([metric(2)]);

    act(() => socket.sendMessage(frame([metric(5)], true)));
    expect(queryClient.getQueryData(metricsKey)).toEqual([metric(2)]);
    act(() => vi.advanceTimersByTime(LIVE_METRIC_BATCH_MS));
    expect(queryClient.getQueryData(metricsKey)).toEqual([metric(2), metric(5)]);
  });

  it.each(["disconnect", "bad final frame"])("recovers an unmerged prefix after %s", async (reason) => {
    vi.spyOn(Math, "random").mockReturnValue(0);
    const recovery = vi.mocked(runsApi.getRunMetricsAfter);
    recovery
      .mockReset()
      .mockResolvedValueOnce([])
      .mockResolvedValueOnce([metric(2), metric(5), metric(9)]);

    const { queryClient, result } = renderLiveHook();
    const first = MockWebSocket.instances[0];

    act(() => first.open());
    await waitFor(() => expect(result.current).toBe("live"));
    act(() => first.sendMessage(frame([metric(2)], true)));

    vi.useFakeTimers();
    act(() => {
      first.sendMessage(frame([metric(5)], false));
      if (reason === "disconnect") first.serverClose();
      else first.sendMessage(frame([metric(9), metric(7)], true));
    });
    expect(first.readyState).toBe(WebSocket.CLOSED);
    expect(queryClient.getQueryData(metricsKey)).toEqual([metric(2)]);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1000);
    });
    const second = MockWebSocket.instances[1];
    act(() => second.open());
    await flushMicrotasks();

    expect(recovery).toHaveBeenLastCalledWith(runId, 2, expect.any(AbortSignal));
    expect(queryClient.getQueryData(metricsKey)).toEqual([metric(2), metric(5), metric(9)]);
  });

  it("does not merge live points ahead of an unfinished HTTP recovery", async () => {
    const page = deferred<MetricFloat[]>();
    vi.mocked(runsApi.getRunMetricsAfter).mockReturnValueOnce(page.promise);
    const { queryClient, result } = renderLiveHook();
    const socket = MockWebSocket.instances[0];

    act(() => socket.open());
    await waitFor(() => expect(result.current).toBe("recovering"));
    act(() => socket.sendMessage(frame([metric(5), metric(7)], true)));
    expect(queryClient.getQueryData(metricsKey)).toBeUndefined();

    page.resolve([metric(1), metric(5)]);
    await flushMicrotasks();

    expect(queryClient.getQueryData(metricsKey)).toEqual([metric(1), metric(5), metric(7)]);
  });
});
