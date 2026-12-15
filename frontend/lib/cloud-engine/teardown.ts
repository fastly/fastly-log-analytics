import type { components } from "./cloud-api.generated";
import { adminServicePath, failure, parseStrictJsonText, readAdminService } from "./engine-utils";

// Cloud bridge for the admin Teardown dialog. The dialog posts the self-hosted
// body (`remove_logging`, `remove_rum`, `remove_bucket`, `remove_cloud_files`,
// `remove_cache`, `token`) and expects a progress stream; Cloud's teardown route
// takes its own option names plus the service generation and typed
// confirmation, rejects unknown fields, and returns a job to step.

type RunJob = (jobId: string, signal: AbortSignal) => Response;

type SelfHostedTeardown = {
  service_id?: unknown;
  token?: unknown;
  remove_logging?: unknown;
  remove_rum?: unknown;
  remove_bucket?: unknown;
  remove_cloud_files?: unknown;
};

/** Maps the dialog's flags onto Cloud's `Teardown` options. */
export function cloudTeardownOptions(input: SelfHostedTeardown) {
  const removeLogging = input.remove_logging === true;
  const removeSnippets = removeLogging || input.remove_rum === true;
  const removeConfig = removeLogging && removeSnippets;
  return {
    remove_logging: removeLogging,
    remove_snippets: removeSnippets,
    delete_fos_keys: removeConfig,
    delete_data: removeConfig && input.remove_cloud_files === true,
    delete_fos_bucket: removeConfig && input.remove_bucket === true,
  };
}

export async function cloudTeardown(request: Request, runJob: RunJob): Promise<Response | null> {
  if (new URL(request.url).pathname !== "/api/provision/teardown" || request.method !== "POST") return null;
  const input = parseStrictJsonText<SelfHostedTeardown>(await request.text());
  if (input instanceof Response) return input;
  if (typeof input?.service_id !== "string" || !input.service_id) return failure("service_id_required", 400);
  if (typeof input.token !== "string" || !input.token) return failure("token_required", 400);
  const serviceId = input.service_id;
  const { signal } = request;

  const read = await readAdminService(adminServicePath(serviceId), signal, "Missing native service generation", false);
  if (read.response) return read.response;
  const { generation } = read;

  const started = await fetch("/api/provision/teardown", {
    method: "POST",
    credentials: "include",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      service_id: serviceId,
      confirm_service_id: serviceId,
      token: input.token,
      generation,
      ...cloudTeardownOptions(input),
    }),
    signal,
  });
  if (!started.ok) return started;
  const { job } = await started.json() as components["schemas"]["ControlJobResponse"];
  if (!job?.id) return failure("Missing native teardown job");
  return runJob(job.id, signal);
}
