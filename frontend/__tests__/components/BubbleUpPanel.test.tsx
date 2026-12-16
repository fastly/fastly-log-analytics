import React from "react";
import { act, cleanup, render, screen, waitFor } from "@testing-library/react";
import { BubbleUpPanel } from "@/components/BubbleUpPanel";
import { useFilterStore } from "@/stores/filterStore";
import { vi, describe, test, expect, afterEach } from "vitest";

const fetchBubble = vi.fn((_request: Request) =>
  Promise.resolve({
    ok: true,
    json: () => Promise.resolve({
      dimensions: [
        {
          dimension: "status",
          divergence: 0.25,
          unique_ratio: 0.5,
          values: [
            { value: "200", sel_share: 0.5, base_share: 0.5, lift: 1.0, delta: 0.0 },
            { value: "500", sel_share: 0.5, base_share: 0.0, lift: 500, delta: 0.5 }
          ]
        }
      ]
    })
  })
);

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
  fetchBubble.mockClear();
  useFilterStore.getState().resetAll();
});

describe("BubbleUpPanel", () => {
  test("refetches with Edge only and keeps typed filters", async () => {
    vi.stubGlobal("fetch", fetchBubble);
    useFilterStore.getState().addFilter("status", "500", ">=");
    render(<BubbleUpPanel startTime={100} endTime={200} />);
    await screen.findByText("500");
    act(() => useFilterStore.getState().toggleEdgeOnly());
    await screen.findByText("500");
    expect(fetchBubble).toHaveBeenCalledTimes(2);
    expect((await fetchBubble.mock.calls[1][0].json()).filters).toEqual({
      edge: { mode: "include", values: ["true"] },
      status: { mode: ">=", values: ["500"] },
    });
  });

  test("renders correctly after fetching", async () => {
    vi.stubGlobal("fetch", fetchBubble);
    render(<BubbleUpPanel startTime={100} endTime={200} baselineStartTime={0} baselineEndTime={100} />);
    await waitFor(() => {
      expect(screen.getByText(/status/i)).toBeInTheDocument();
    });
    expect(screen.getByText("200")).toBeInTheDocument();
    expect(screen.getByText("500")).toBeInTheDocument();
  });
});
