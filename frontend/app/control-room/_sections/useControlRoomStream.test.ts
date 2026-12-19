import { describe, expect, it } from "vitest";

import { cloudErrorsConnected, mergeCloudTicks, type MetricsTick } from "./useControlRoomStream";


describe("Cloud Control Room error connection state", () => {
  it("reports HTTP failures as disconnected even after a previous successful response", () => {
    expect(cloudErrorsConnected({ isError: false, isSuccess: true, isFetching: false })).toBe(true);
    expect(cloudErrorsConnected({ isError: true, isSuccess: true, isFetching: false })).toBe(false);
    expect(cloudErrorsConnected({ isError: false, isSuccess: false, isFetching: true })).toBe(true);
  });
});

describe("mergeCloudTicks", () => {
  const realTick: MetricsTick = {
    event: "metrics_tick",
    event_schema_version: 2,
    timestamp: "2026-12-19T22:15:36Z",
    status: "ok",
    data: { requests_per_second: 1, error_rate: null, cache_hit_ratio: 1, bandwidth_mbps: 6.3 },
  };
  const gapTick: MetricsTick = {
    event: "metrics_tick",
    event_schema_version: 2,
    timestamp: "2026-12-19T22:15:40Z",
    status: "ok",
    data: { requests_per_second: null, error_rate: null, cache_hit_ratio: null, bandwidth_mbps: null, shield_hit_ratio: null },
  };
  const rtDownTick: MetricsTick = {
    event: "metrics_tick",
    event_schema_version: 1,
    timestamp: "2026-12-19T22:15:42Z",
    status: "rt_down",
    data: { requests_per_second: 1, error_rate: null, cache_hit_ratio: 1, bandwidth_mbps: 6.3 },
  };

  it("ignores all-null gap ticks so live KPIs and freshness stay intact", () => {
    expect(mergeCloudTicks([realTick], [gapTick])).toEqual([realTick]);
    expect(mergeCloudTicks([], [gapTick])).toEqual([]);
  });

  it("keeps rt_down ticks so the RT unavailable banner still surfaces", () => {
    expect(mergeCloudTicks([realTick], [rtDownTick])).toEqual([realTick, rtDownTick]);
  });
});
