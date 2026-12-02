import React from "react";
import { render, screen, waitFor } from "@testing-library/react";
import { BubbleUpPanel } from "@/components/BubbleUpPanel";
import { vi, describe, test, expect } from "vitest";

// Mock fetch
global.fetch = vi.fn(() =>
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
) as unknown as typeof fetch;

vi.mock("@/stores/filterStore", () => ({
  useFilterStore: () => ({
    filters: {},
    addFilter: vi.fn()
  })
}));

describe("BubbleUpPanel", () => {
  test("renders correctly after fetching", async () => {
    render(<BubbleUpPanel startTime={100} endTime={200} baselineStartTime={0} baselineEndTime={100} />);
    await waitFor(() => {
      expect(screen.getByText(/status/i)).toBeInTheDocument();
    });
    expect(screen.getByText("200")).toBeInTheDocument();
    expect(screen.getByText("500")).toBeInTheDocument();
  });
});
