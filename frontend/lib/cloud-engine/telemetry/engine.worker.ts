import { createWorkerRpcHost } from "../worker-rpc";
import {
  prefetchLive,
  readFosDeletions,
  readIngestLifecycle,
  readLogs,
  type OpsKind,
  type ReadFosDeletionsOptions,
  type ReadIngestLifecycleOptions,
  type ReadLogsOptions,
} from "./engine";
import { browserOpsSource, type OpsIdentity } from "./sources";

type JobMessage =
  | {
      id: number;
      type?: string;
      op?: "logs";
      options: Omit<ReadLogsOptions, "signal" | "onProgress">;
      pageLoadId?: string | null;
      identity?: OpsIdentity;
      reportApiCalls?: boolean;
    }
  | {
      id: number;
      type?: string;
      op: "ingestLifecycle";
      options: Omit<ReadIngestLifecycleOptions, "signal" | "onProgress">;
      pageLoadId?: string | null;
      identity?: OpsIdentity;
      reportApiCalls?: boolean;
    }
  | {
      id: number;
      type?: string;
      op: "fosDeletions";
      options: Omit<ReadFosDeletionsOptions, "signal" | "onProgress">;
      pageLoadId?: string | null;
      identity?: OpsIdentity;
      reportApiCalls?: boolean;
    }
  | {
      id: number;
      type?: string;
      op: "prefetchLive";
      options: { kind: OpsKind; fromMs: number; serviceId?: string };
      pageLoadId?: string | null;
      identity?: OpsIdentity;
      reportApiCalls?: boolean;
    };

self.onmessage = createWorkerRpcHost<JobMessage>(async (msg, ctx) => {
  const source = browserOpsSource(
    self.location.origin,
    msg.identity,
    {
      getPageLoadId: () => msg.pageLoadId ?? "",
      serviceId: "serviceId" in msg.options ? msg.options.serviceId : undefined,
      onApiCall: msg.reportApiCalls
        ? (call) => ctx.post({ id: msg.id, type: "apiCall", call })
        : undefined,
    },
  );
  const signal = ctx.signal;
  if (msg.op === "prefetchLive") {
    await prefetchLive(source, msg.options.kind, msg.options.fromMs, signal);
    ctx.post({ id: msg.id, type: "result", result: undefined });
    return;
  }
  const onProgress = (progress: unknown) => ctx.post({ id: msg.id, type: "progress", progress });
  const result =
    msg.op === "ingestLifecycle"
      ? await readIngestLifecycle(source, { ...msg.options, signal, onProgress })
      : msg.op === "fosDeletions"
        ? await readFosDeletions(source, { ...msg.options, signal, onProgress })
        : await readLogs(source, { ...msg.options, signal, onProgress });
  ctx.post({ id: msg.id, type: "result", result });
});
