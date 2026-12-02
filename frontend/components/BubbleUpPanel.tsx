import React, { useState, useEffect } from "react";
import { adminFetch } from "@/lib/api";
import { useFilterStore } from "@/stores/filterStore";
import { buildFiltersPayload } from "@/types/api";
import { Skeleton } from "@/components/ui/skeleton";
import { Button } from "@/components/ui/button";
import { PinToCasebookButton } from "@/components/Casebooks/PinToCasebookButton";

interface BubbleUpValueItem {
  value: string | number;
  sel_share: number;
  base_share: number;
  lift: number;
  delta: number;
}

interface BubbleUpDimension {
  dimension: string;
  divergence: number;
  values: BubbleUpValueItem[];
}

interface BubbleUpData {
  dimensions?: BubbleUpDimension[];
}

export function BubbleUpPanel({
  startTime,
  endTime,
  baselineStartTime,
  baselineEndTime,
}: {
  startTime: number;
  endTime: number;
  baselineStartTime: number;
  baselineEndTime: number;
}) {
  const [state, setState] = useState<{
    key: string;
    data: BubbleUpData | null;
    error: string | null;
  }>({ key: "", data: null, error: null });
  const { filters, addFilter } = useFilterStore();
  const filterPayload = React.useMemo(
    () => (Array.isArray(filters) ? buildFiltersPayload(filters) : filters),
    [filters],
  );
  const requestKey = JSON.stringify({
    startTime,
    endTime,
    baselineStartTime,
    baselineEndTime,
    filters: filterPayload,
  });

  useEffect(() => {
    const controller = new AbortController();
    adminFetch("/api/dashboard/bubbleup", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        start_time: new Date(startTime).toISOString(),
        end_time: new Date(endTime).toISOString(),
        baseline_start_time: new Date(baselineStartTime).toISOString(),
        baseline_end_time: new Date(baselineEndTime).toISOString(),
        filters: filterPayload,
      }),
      signal: controller.signal,
    })
      .then((r) => {
        if (!r.ok) throw new Error(`Failed to load BubbleUp (HTTP ${r.status})`);
        return r.json();
      })
      .then((d: BubbleUpData) => {
        if (controller.signal.aborted) return;
        setState({ key: requestKey, data: d, error: null });
      })
      .catch((err: unknown) => {
        if (controller.signal.aborted) return;
        setState({
          key: requestKey,
          data: null,
          error: err instanceof Error ? err.message : "Failed to load BubbleUp",
        });
      });
    return () => {
      controller.abort();
    };
  }, [startTime, endTime, baselineStartTime, baselineEndTime, filterPayload, requestKey]);

  const isLoading = state.key !== requestKey;
  const error = !isLoading ? state.error : null;
  const data = !isLoading ? state.data : null;

  if (isLoading) return <Skeleton className="h-[400px] w-full" />;
  if (error) {
    return <div className="p-4 text-sm text-red-600" role="alert">{error}</div>;
  }
  if (!data || !data.dimensions || data.dimensions.length === 0) {
    return <div className="p-4 text-sm text-muted-foreground">No differential data found.</div>;
  }

  const topDim = data.dimensions[0];
  const dimSummary = data.dimensions
    .slice(0, 3)
    .map((d) => {
      const topVal = d.values[0];
      return topVal
        ? `${d.dimension}: ${topVal.value} (${topVal.lift.toFixed(1)}x lift)`
        : `${d.dimension} (score ${d.divergence.toFixed(2)})`;
    })
    .join("; ");

  return (
    <div className="bubbleup-panel space-y-6" data-testid="bubbleup-panel">
      <div className="flex items-center justify-between gap-2">
        <span className="text-xs font-medium text-muted-foreground">
          {data.dimensions.length} differential dimension{data.dimensions.length === 1 ? "" : "s"}
        </span>
        <PinToCasebookButton
          size="xs"
          variant="outline"
          evidence={{
            id: `bubbleup-${startTime}-${endTime}`,
            kind: "bubbleup",
            title: topDim
              ? `BubbleUp: ${topDim.dimension} (score ${topDim.divergence.toFixed(2)})`
              : "BubbleUp Differential",
            subtitle: `${data.dimensions.length} dimensions compared`,
            summary: dimSummary,
            href: "/dashboard",
          }}
          defaultCoverage={`${new Date(startTime).toISOString()} to ${new Date(endTime).toISOString()} vs baseline`}
        />
      </div>
      {data.dimensions.map((dim) => (
        <div key={dim.dimension} className="rounded-md border p-4">
          <h4 className="font-semibold capitalize mb-2">{dim.dimension.replace(/_/g, ' ')} <span className="text-xs font-normal text-muted-foreground ml-2">(Score: {dim.divergence.toFixed(2)})</span></h4>
          <ul className="space-y-2 text-sm">
            {dim.values.map((v) => (
              <li key={v.value} className="flex flex-col sm:flex-row sm:justify-between sm:items-center py-1 border-b last:border-0">
                <span className="font-medium truncate max-w-[200px]" title={String(v.value)}>{v.value}</span>
                <span className="text-xs text-muted-foreground">
                  <span className="inline-block w-24">Sel: {(v.sel_share * 100).toFixed(1)}%</span>
                  <span className="inline-block w-24">Base: {(v.base_share * 100).toFixed(1)}%</span>
                  <span className="inline-block w-16">Lift: {v.lift.toFixed(1)}x</span>
                  <span className="inline-block w-16">Δ: {(v.delta * 100).toFixed(1)}%</span>
                </span>
                <div className="flex gap-2 mt-1 sm:mt-0">
                  <Button variant="outline" size="sm" className="h-6 text-xs px-2" onClick={() => addFilter(dim.dimension, String(v.value), 'include')}>+ Filter</Button>
                  <Button variant="outline" size="sm" className="h-6 text-xs px-2" onClick={() => addFilter(dim.dimension, String(v.value), 'exclude')}>- Exclude</Button>
                </div>
              </li>
            ))}
          </ul>
        </div>
      ))}
    </div>
  );
}
