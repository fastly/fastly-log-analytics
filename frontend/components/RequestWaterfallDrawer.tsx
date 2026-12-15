'use client'

import React, { useEffect, useState } from "react";
import { Dialog, DialogContent, DialogHeader, DialogTitle } from "@/components/ui/dialog";
import { Badge } from "@/components/ui/badge";
import { useEffectiveServiceId } from "@/hooks/useBootstrap";
import { adminFetch } from "@/lib/api";

export type WaterfallParams = {
  rid?: string;
  trace_id?: string;
  edge_sid?: string;
  url?: string;
  timestamp?: string;
};

type WaterfallSpan = {
  name: string;
  category?: string;
  start_ms?: number;
  duration_ms?: number;
  duration?: number;
  status?: number | null;
};

type WaterfallData = {
  rid?: string | null;
  trace_id?: string | null;
  edge_sid?: string | null;
  spans?: WaterfallSpan[];
  vitals?: Record<string, { value?: number; rating?: string | null }>;
  errors?: Array<{ timestamp?: string | null; message?: string; file?: string; line?: number | null }>;
  cmcd?: Record<string, unknown>;
};

export function RequestWaterfallDrawer({
  isOpen,
  onClose,
  params,
  traceUrlTemplate,
}: {
  isOpen: boolean;
  onClose: () => void;
  params: WaterfallParams | null;
  traceUrlTemplate?: string;
}) {
  const serviceId = useEffectiveServiceId() || "default";
  const requestKey =
    isOpen && params
      ? `${serviceId}:${params.rid ?? ""}:${params.trace_id ?? ""}:${params.edge_sid ?? ""}:${params.url ?? ""}:${params.timestamp ?? ""}`
      : null;
  const [fetchState, setFetchState] = useState<{
    key: string | null;
    data: WaterfallData | null;
    error: string | null;
  }>({ key: null, data: null, error: null });

  useEffect(() => {
    if (!requestKey || !params) return;
    let cancelled = false;
    const controller = new AbortController();
    const qs = new URLSearchParams();
    if (params.rid) qs.set("rid", params.rid);
    if (params.trace_id) qs.set("trace_id", params.trace_id);
    if (params.edge_sid) qs.set("edge_sid", params.edge_sid);
    if (params.url) qs.set("url", params.url);
    if (params.timestamp) qs.set("timestamp", params.timestamp);

    adminFetch(`/api/services/${encodeURIComponent(serviceId)}/rum/waterfall?${qs.toString()}`, {
      signal: controller.signal,
    })
      .then((r) => {
        if (!r.ok) throw new Error(`HTTP ${r.status}`);
        return r.json();
      })
      .then((d) => {
        if (cancelled) return;
        setFetchState({
          key: requestKey,
          data: d?.found && d?.waterfall ? (d.waterfall as WaterfallData) : null,
          error: null,
        });
      })
      .catch((err: unknown) => {
        if (cancelled) return;
        setFetchState({
          key: requestKey,
          data: null,
          error: err instanceof Error ? err.message : "Failed to load waterfall",
        });
      });

    return () => {
      cancelled = true;
      controller.abort();
    };
  }, [requestKey, params, serviceId]);

  const loading = Boolean(requestKey && fetchState.key !== requestKey);
  const data = requestKey && fetchState.key === requestKey ? fetchState.data : null;
  const errorMsg = requestKey && fetchState.key === requestKey ? fetchState.error : null;

  const spans = data?.spans ?? [];
  const maxEndMs = spans.reduce((acc, s) => {
    const start = Number(s.start_ms ?? 0);
    const dur = Number(s.duration_ms ?? s.duration ?? 0);
    return Math.max(acc, start + dur);
  }, 1);

  const traceHref =
    data?.trace_id && traceUrlTemplate && traceUrlTemplate.includes("{trace_id}")
      ? traceUrlTemplate.replace("{trace_id}", encodeURIComponent(data.trace_id))
      : null;

  return (
    <Dialog open={isOpen} onOpenChange={(open) => { if (!open) onClose(); }}>
      <DialogContent className="max-w-3xl max-h-[90vh] overflow-y-auto">
        <DialogHeader>
          <DialogTitle>Request Waterfall</DialogTitle>
        </DialogHeader>
        <div className="overflow-y-auto">
          {loading ? (
            <div className="p-4 text-center text-sm text-muted-foreground">Loading waterfall...</div>
          ) : errorMsg ? (
            <div className="p-4 text-center text-sm text-red-600">{errorMsg}</div>
          ) : !data ? (
            <div className="p-4 text-center text-sm text-muted-foreground">No waterfall data found for these parameters.</div>
          ) : (
            <div className="flex flex-col gap-4 p-4">
              <div className="flex flex-wrap items-center gap-2 text-xs">
                <Badge variant="outline">Trace ID: {data.trace_id || "N/A"}</Badge>
                {data.rid && <Badge variant="outline">Request ID: {data.rid}</Badge>}
                {data.edge_sid && <Badge variant="outline">Session ID: {data.edge_sid}</Badge>}
                {traceHref && (
                  <a
                    href={traceHref}
                    target="_blank"
                    rel="noreferrer"
                    className="ml-2 text-blue-500 hover:underline"
                  >
                    Open in external APM
                  </a>
                )}
              </div>

              <div className="flex flex-wrap gap-2">
                {data.rid && (
                  <a
                    href={`/rum?rid=${encodeURIComponent(data.rid)}`}
                    className="inline-flex items-center justify-center rounded-md border border-input bg-background px-3 py-1.5 text-xs font-medium hover:bg-accent hover:text-accent-foreground"
                  >
                    RUM
                  </a>
                )}
                {data.edge_sid && (
                  <a
                    href={`/sessions?edge_sid=${encodeURIComponent(data.edge_sid)}`}
                    className="inline-flex items-center justify-center rounded-md border border-input bg-background px-3 py-1.5 text-xs font-medium hover:bg-accent hover:text-accent-foreground"
                  >
                    Sessions
                  </a>
                )}
                {data.rid && (
                  <a
                    href={`/query?rid=${encodeURIComponent(data.rid)}`}
                    className="inline-flex items-center justify-center rounded-md border border-input bg-background px-3 py-1.5 text-xs font-medium hover:bg-accent hover:text-accent-foreground"
                  >
                    Query
                  </a>
                )}
              </div>

              <div>
                <h3 className="font-semibold text-sm mb-2">Timeline Spans</h3>
                <ul className="space-y-2">
                  {spans.map((span) => {
                    const start = Number(span.start_ms ?? 0);
                    const dur = Number(span.duration_ms ?? span.duration ?? 0);
                    const leftPct = Math.min(100, Math.max(0, (start / maxEndMs) * 100));
                    const widthPct = Math.min(100 - leftPct, Math.max(2, (dur / maxEndMs) * 100));
                    const barColor =
                      span.category === "origin"
                        ? "bg-amber-500"
                        : span.category === "rum"
                          ? "bg-emerald-500"
                          : "bg-blue-500";
                    return (
                      <li key={`${span.category ?? "edge"}-${span.name}-${start}-${dur}`} className="text-xs">
                        <div className="flex justify-between mb-1">
                          <span className="font-medium truncate">{span.name}</span>
                          <span className="font-mono text-muted-foreground">{dur} ms</span>
                        </div>
                        <div className="h-2 w-full rounded bg-muted relative overflow-hidden">
                          <div
                            className={`h-full rounded ${barColor}`}
                            style={{ marginLeft: `${leftPct}%`, width: `${widthPct}%` }}
                          />
                        </div>
                      </li>
                    );
                  })}
                  {spans.length === 0 && (
                    <li className="text-sm text-muted-foreground">No spans recorded.</li>
                  )}
                </ul>
              </div>

              {data.vitals && Object.keys(data.vitals).length > 0 && (
                <div>
                  <h3 className="font-semibold text-sm mb-2">Web Vitals</h3>
                  <div className="grid grid-cols-2 sm:grid-cols-3 gap-2">
                    {Object.entries(data.vitals).map(([metric, info]) => (
                      <div key={metric} className="rounded border p-2 text-xs">
                        <div className="uppercase text-muted-foreground">{metric}</div>
                        <div className="font-mono font-semibold">{info?.value ?? "—"}</div>
                      </div>
                    ))}
                  </div>
                </div>
              )}

              {data.errors && data.errors.length > 0 && (
                <div>
                  <h3 className="font-semibold text-sm mb-2">Client Errors</h3>
                  <ul className="space-y-1 text-xs">
                    {data.errors.map((err) => (
                      <li key={`${err.timestamp ?? ""}-${err.file ?? ""}-${err.line ?? 0}-${err.message ?? ""}`} className="rounded border border-red-200 bg-red-50/40 p-2 font-mono">
                        {err.message} {err.file ? `(${err.file}:${err.line ?? 0})` : ""}
                      </li>
                    ))}
                  </ul>
                </div>
              )}

              {data.cmcd && Object.keys(data.cmcd).length > 0 && (
                <div>
                  <h3 className="font-semibold text-sm mb-2">CMCD</h3>
                  <div className="flex flex-wrap gap-2">
                    {Object.entries(data.cmcd).map(([k, v]) => (
                      <Badge key={k} variant="secondary" className="font-mono text-xs">
                        {k}={String(v)}
                      </Badge>
                    ))}
                  </div>
                </div>
              )}
            </div>
          )}
        </div>
      </DialogContent>
    </Dialog>
  );
}
