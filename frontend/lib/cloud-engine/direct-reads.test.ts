import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { flushDirectReads, noteDirectRead } from "./direct-reads";

const read = (headers: Record<string, string>) => new Response("x", { status: 206, headers });
const fetchMock = vi.fn(async (..._args: unknown[]) => new Response(null, { status: 204 }));
const posted = () =>
  fetchMock.mock.calls.map(([url, init]) => [url, JSON.parse((init as RequestInit).body as string)]);

describe("direct storage reads", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    fetchMock.mockClear();
    vi.stubGlobal("fetch", fetchMock);
  });
  afterEach(() => {
    flushDirectReads();
    vi.useRealTimers();
    vi.unstubAllGlobals();
  });

  it("sends one aggregated beacon for the reads Compute never saw", () => {
    const miss = { "x-fla-cdn-cache": "MISS", "content-length": "100" };
    noteDirectRead("https://fla.test", "s/processed/ops/a.parquet", read(miss));
    noteDirectRead("https://fla.test", "s/processed/ops/b.parquet", read(miss));
    noteDirectRead(
      "https://fla.test",
      "s/processed/rum/c.parquet",
      read({ "x-fla-cdn-cache": "HIT", "content-length": "7" }),
    );
    noteDirectRead("https://fla.test", "s/processed/request/d.parquet", read({ "x-fla-cdn-cache": "MISS" }));
    expect(fetchMock).not.toHaveBeenCalled();
    vi.advanceTimersByTime(5_000);
    expect(posted()).toEqual([
      [
        "https://fla.test/api/telemetry/query",
        { direct_reads: { pq_ops: [0, 0, 2, 200], pq_rum: [1, 7, 0, 0], pq_request: [0, 0, 1, 0] } },
      ],
    ]);
  });

  it("ignores reads that went through Compute or carry no cache verdict", () => {
    noteDirectRead("", "s/processed/ops/a.parquet", read({ "x-fla-cdn-cache": "MISS", "x-fla-vcpu-ms": "3" }));
    noteDirectRead("", "s/processed/ops/a.parquet", read({}));
    vi.advanceTimersByTime(5_000);
    expect(fetchMock).not.toHaveBeenCalled();
  });
});
