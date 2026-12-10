// @vitest-environment node
import { afterEach, expect, it, vi } from "vitest";
import { SourceCoverageError } from "./source-coverage";
import { BaseWorkerRpcClient, createWorkerRpcHost } from "./worker-rpc";
import { ManifestRequestError } from "./dashboard/catalog-manifest";

afterEach(() => vi.unstubAllGlobals());

it("preserves source coverage errors across worker RPC", async () => {
  const host = createWorkerRpcHost(async () => { throw new SourceCoverageError(); });
  const worker = {
    onmessage: null as ((event: MessageEvent) => void) | null,
    onerror: null,
    postMessage: (message: unknown) => void host({ data: message } as MessageEvent),
    terminate: vi.fn(),
  };
  vi.stubGlobal("Worker", class {});
  vi.stubGlobal("self", { postMessage: (message: unknown) => worker.onmessage?.({ data: message } as MessageEvent) });
  class Client extends BaseWorkerRpcClient<{ id: number; type: string }> {
    run(): Promise<void> {
      const target = this.getWorker(() => {})!;
      const id = this.allocateId();
      return new Promise((_resolve, reject) => {
        this.registerJob(id, target, undefined, reject);
        target.postMessage({ id, type: "run" });
      });
    }
  }
  const client = new Client(() => worker as unknown as Worker);
  await expect(client.run()).rejects.toBeInstanceOf(SourceCoverageError);
  client.terminate();
});

it.each([
  new ManifestRequestError(503, "catalog_head_behind"),
  new ManifestRequestError(413, "catalog_discovery_too_large"),
  new Error("ordinary worker failure"),
])("preserves the error contract across structured-cloned worker RPC: %s", async (failure) => {
  const host = createWorkerRpcHost(async () => { throw failure; });
  const worker = {
    onmessage: null as ((event: MessageEvent) => void) | null,
    onerror: null,
    postMessage: (message: unknown) => void host({ data: structuredClone(message) } as MessageEvent),
    terminate: vi.fn(),
  };
  vi.stubGlobal("Worker", class {});
  vi.stubGlobal("self", {
    postMessage: (message: unknown) => worker.onmessage?.({ data: structuredClone(message) } as MessageEvent),
  });
  class Client extends BaseWorkerRpcClient<{ id: number; type: string }> {
    run(): Promise<void> {
      const target = this.getWorker(() => {})!;
      const id = this.allocateId();
      return new Promise((_resolve, reject) => {
        this.registerJob(id, target, undefined, reject);
        target.postMessage({ id, type: "run" });
      });
    }
  }
  const client = new Client(() => worker as unknown as Worker);
  try {
    const outcome = await client.run().then(() => null, (error: unknown) => error);
    expect(outcome).toBeInstanceOf(failure.constructor);
    expect(outcome).toMatchObject({
      message: failure.message,
      ...(failure instanceof ManifestRequestError ? { status: failure.status, code: failure.code } : {}),
    });
    if (!(failure instanceof ManifestRequestError))
      expect(outcome).not.toBeInstanceOf(ManifestRequestError);
  } finally {
    client.terminate();
  }
});
