// @vitest-environment node
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  clearServiceStatsCache,
  fastlyReportedFromStats,
  valueStatsDecorator,
  type LoggedHour,
  type ServiceStats,
} from "./value-stats";

const HOUR = 3_600_000;
const H0 = Date.UTC(2026, 10, 5, 10);

const stats = (hours: [number, number, number, number][], extra: Partial<ServiceStats> = {}): ServiceStats => ({
  service_id: "svc-1", from: H0 / 1000, to: (H0 + 6 * HOUR) / 1000, sample_rate: 100, edge_only: false,
  hours: hours.map(([at, requests, bandwidth_bytes, hits]) => ({ start_time: at / 1000, requests, bandwidth_bytes, hits })),
  ...extra,
});

const logged: LoggedHour[] = [
  [H0 - HOUR, 7, 70],
  [H0, 90, 900],
  [H0 + HOUR, 95, 950],
  [H0 + 2 * HOUR, 50, 500],
];

describe("fastlyReportedFromStats", () => {
  it("excludes earlier logged rows when Compute narrows the comparison after a sampling change", () => {
    const reported = stats([[H0 + HOUR, 100, 1000, 90]], { from: (H0 + HOUR) / 1000 });
    expect(fastlyReportedFromStats(reported, logged, H0, H0 + 2 * HOUR)).toMatchObject({
      window_start: "2026-11-05T11:00:00Z", logged_requests: 95, logged_bandwidth_bytes: 950,
    });
  });

  it("compares the whole hours Fastly reported, up to the logs' coverage, with the logs over the same hours", () => {
    const got = fastlyReportedFromStats(
      stats([[H0, 100, 1000, 80], [H0 + HOUR, 100, 1000, 90], [H0 + 2 * HOUR, 100, 1000, 90]]),
      logged, H0 - 30 * 60_000, H0 + 2 * HOUR + 59 * 60_000,
    );
    expect(got).toEqual({
      window_start: "2026-11-05T10:00:00Z",
      window_end: "2026-11-05T12:00:00Z",
      requests: 200,
      bandwidth_bytes: 2000,
      hit_requests: 170,
      origin_offload_pct: 85,
      sample_rate: 100,
      edge_only: false,
      logged_requests: 185,
      logged_bandwidth_bytes: 1850,
    });
  });

  it("is null without a reported hour in the window or for another service", () => {
    expect(fastlyReportedFromStats(stats([]), logged, H0, H0 + 3 * HOUR)).toBeNull();
    expect(fastlyReportedFromStats(stats([[H0 + 2 * HOUR, 1, 1, 1]]), logged, H0, H0 + 2 * HOUR)).toBeNull();
    expect(fastlyReportedFromStats(stats([[H0, 1, 1, 1]]), logged, H0, H0 + HOUR, "svc-2")).toBeNull();
    expect(fastlyReportedFromStats({ latest_log_at: "x" } as never, logged, H0, H0 + HOUR)).toBeNull();
  });

  it("keeps the sampling settings and leaves offload unknown without requests", () => {
    const got = fastlyReportedFromStats(stats([[H0, 0, 0, 0]], { sample_rate: 10, edge_only: true }), logged, H0, H0 + HOUR);
    expect(got).toMatchObject({ requests: 0, origin_offload_pct: null, sample_rate: 10, edge_only: true });
  });
});

describe("valueStatsDecorator", () => {
  const params = { sections: ["overview", "network"], service_id: "svc-1" };
  const start = new Date(H0).toISOString();
  const end = new Date(H0 + 2 * HOUR).toISOString();
  const answer = () => ({
    overview: { total_requests: 185 },
    network: { total_requests: 185 },
    rollup: {
      data_from: start, data_through: end, approximate: [], lower_bound: [],
      logged_hours: logged,
    },
  });
  const fetchMock = vi.fn();

  beforeEach(() => {
    clearServiceStatsCache();
    fetchMock.mockReset();
    vi.stubGlobal("fetch", fetchMock);
  });

  afterEach(() => {
    vi.useRealTimers();
    vi.unstubAllGlobals();
  });

  it("starts the Stats read before the summaries answer and attaches its comparison without the logged hours", async () => {
    fetchMock.mockResolvedValue(Response.json(stats([[H0, 100, 1000, 80], [H0 + HOUR, 100, 1000, 90]])));
    const finish = valueStatsDecorator(start, end, params);
    expect(fetchMock).toHaveBeenCalledTimes(1);
    expect(String(fetchMock.mock.calls[0][0])).toMatch(new RegExp(`/api/admin/usage/service-stats\\?from=${H0}&to=${H0 + 2 * HOUR}$`));
    const out = await finish(answer()) as Record<string, unknown>;
    expect(out.rollup).toEqual({ data_from: start, data_through: end, approximate: [], lower_bound: [] });
    expect(out.fastly_reported).toMatchObject({ requests: 200, logged_requests: 185, window_end: "2026-11-05T12:00:00Z" });
  });

  it("omits the comparison when Stats is refused, and doesn't ask again for the same range", async () => {
    fetchMock.mockResolvedValue(Response.json({ error: "forbidden" }, { status: 403 }));
    const out = await valueStatsDecorator(start, end, params)(answer()) as Record<string, unknown>;
    expect(out).not.toHaveProperty("fastly_reported");
    expect(out.rollup).not.toHaveProperty("logged_hours");
    await valueStatsDecorator(start, end, params)(answer());
    expect(fetchMock).toHaveBeenCalledTimes(1);
  });

  it("waits up to 5s for a slower Compute Stats read before dropping the comparison", async () => {
    vi.useFakeTimers();
    fetchMock.mockImplementation(() => new Promise((resolve) => {
      setTimeout(() => resolve(Response.json(stats([[H0, 100, 1000, 80], [H0 + HOUR, 100, 1000, 90]]))), 2_500);
    }));
    const pending = valueStatsDecorator(start, end, params)(answer());
    await vi.advanceTimersByTimeAsync(2_500);
    const out = await pending as Record<string, unknown>;
    expect(out.fastly_reported).toMatchObject({ requests: 200, logged_requests: 185 });
  });

  it("doesn't hold the answer for a slow Stats read", async () => {
    vi.useFakeTimers();
    fetchMock.mockReturnValue(new Promise(() => {}));
    const pending = valueStatsDecorator(start, end, params)(answer());
    await vi.advanceTimersByTimeAsync(5_000);
    expect(await pending).not.toHaveProperty("fastly_reported");
  });

  it("reads nothing for the network section alone, beyond 31 days, or once the range is in the future", async () => {
    const out = await valueStatsDecorator(start, end, { sections: ["network"] })({ network: {}, rollup: { data_through: end } });
    expect(out).toEqual({ network: {}, rollup: { data_through: end } });
    valueStatsDecorator(new Date(H0 - 32 * 24 * HOUR).toISOString(), end, params);
    valueStatsDecorator(new Date(Date.now() + HOUR).toISOString(), new Date(Date.now() + 3 * HOUR).toISOString(), params);
    expect(fetchMock).not.toHaveBeenCalled();
  });

  it("isolates cached service stats across clearDashboardData, setDashboardCacheIdentity, service_id, and mid-flight epoch resets", async () => {
    const { clearDashboardData, setDashboardCacheIdentity } = await import("./dashboard/client");
    let allowAdmin = true;
    fetchMock.mockImplementation(async () => {
      if (!allowAdmin) return Response.json({ error: "forbidden" }, { status: 403 });
      return Response.json(stats([[H0, 100, 1000, 80], [H0 + HOUR, 100, 1000, 90]]));
    });

    await setDashboardCacheIdentity("alice:admin");
    const aliceOut = await valueStatsDecorator(start, end, params)(answer()) as Record<string, unknown>;
    expect(aliceOut.fastly_reported).toMatchObject({ requests: 200 });
    expect(fetchMock).toHaveBeenCalledTimes(1);

    // Different service_id must not hit svc-1's cache entry:
    fetchMock.mockImplementationOnce(async () =>
      Response.json(stats([[H0, 40, 400, 30], [H0 + HOUR, 40, 400, 30]], { service_id: "svc-2" })),
    );
    const svc2Out = await valueStatsDecorator(start, end, { ...params, service_id: "svc-2" })(answer()) as Record<string, unknown>;
    expect(svc2Out.fastly_reported).toMatchObject({ requests: 80 });
    expect(fetchMock).toHaveBeenCalledTimes(2);

    // Switch identity to non-admin Bob: must NOT leak Alice's cached fastly_reported metrics!
    allowAdmin = false;
    await setDashboardCacheIdentity("bob:analyst-no-pii");
    const bobOut = await valueStatsDecorator(start, end, params)(answer()) as Record<string, unknown>;
    expect(bobOut).not.toHaveProperty("fastly_reported");
    expect(fetchMock).toHaveBeenCalledTimes(3);

    // Switch back to Admin Alice: Bob's 403 must NOT poison Alice's fastly_reported!
    allowAdmin = true;
    await setDashboardCacheIdentity("alice:admin");
    const aliceAgain = await valueStatsDecorator(start, end, params)(answer()) as Record<string, unknown>;
    expect(aliceAgain.fastly_reported).toMatchObject({ requests: 200 });
    expect(fetchMock).toHaveBeenCalledTimes(4);

    allowAdmin = false;
    await clearDashboardData();
    const afterLogout = await valueStatsDecorator(start, end, params)(answer()) as Record<string, unknown>;
    expect(afterLogout).not.toHaveProperty("fastly_reported");
    expect(fetchMock).toHaveBeenCalledTimes(5);

    // In-flight Admin fetch resolving after clearServiceStatsCache() must be discarded:
    clearServiceStatsCache();
    allowAdmin = true;
    let resolveInFlight!: (res: Response) => void;
    fetchMock.mockImplementationOnce(
      () => new Promise<Response>((resolve) => { resolveInFlight = resolve; }),
    );
    const finishInFlight = valueStatsDecorator(start, end, params);
    clearServiceStatsCache();
    resolveInFlight(Response.json(stats([[H0, 100, 1000, 80], [H0 + HOUR, 100, 1000, 90]])));
    const discardedOut = await finishInFlight(answer()) as Record<string, unknown>;
    expect(discardedOut).not.toHaveProperty("fastly_reported");
  });

  it("reuses sessionStorage stats across same-identity warm reload without refetching, and clears on identity change or logout", async () => {
    const makeStorage = (): Storage => {
      const data = new Map<string, string>();
      return {
        get length() { return data.size; },
        clear() { data.clear(); },
        getItem(k: string) { return data.get(k) ?? null; },
        key(i: number) { return Array.from(data.keys())[i] ?? null; },
        removeItem(k: string) { data.delete(k); },
        setItem(k: string, v: string) { data.set(k, v); },
      };
    };
    const localShim = makeStorage();
    const sessionShim = makeStorage();
    vi.stubGlobal("localStorage", localShim);
    vi.stubGlobal("sessionStorage", sessionShim);

    fetchMock.mockImplementation(async () =>
      Response.json(stats([[H0, 100, 1000, 80], [H0 + HOUR, 100, 1000, 90]])),
    );

    const { setDashboardCacheIdentity } = await import("./dashboard/client");
    await setDashboardCacheIdentity("alice:admin");
    const first = await valueStatsDecorator(start, end, params)(answer()) as Record<string, unknown>;
    expect(first.fastly_reported).toMatchObject({ requests: 200 });
    expect(fetchMock).toHaveBeenCalledTimes(1);
    expect(sessionShim.length).toBe(1);

    vi.resetModules();
    vi.stubGlobal("fetch", fetchMock);
    vi.stubGlobal("localStorage", localShim);
    vi.stubGlobal("sessionStorage", sessionShim);

    const reloadedClient = await import("./dashboard/client");
    const reloadedStats = await import("./value-stats");
    await reloadedClient.setDashboardCacheIdentity("alice:admin");
    const warmOut = await reloadedStats.valueStatsDecorator(start, end, params)(answer()) as Record<string, unknown>;
    expect(warmOut.fastly_reported).toMatchObject({ requests: 200 });
    expect(fetchMock).toHaveBeenCalledTimes(1);

    await reloadedClient.setDashboardCacheIdentity("bob:analyst-no-pii");
    expect(sessionShim.length).toBe(0);

    await reloadedClient.setDashboardCacheIdentity("alice:admin");
    await reloadedStats.valueStatsDecorator(start, end, params)(answer());
    expect(sessionShim.length).toBe(1);
    await reloadedClient.clearDashboardData();
    expect(sessionShim.length).toBe(0);
  });
});
