export const SCOPED_BOOTSTRAP_HEADER = "x-fla-scoped-bootstrap";

let latestBootstrapActiveServiceId: string | null = null;

export function getLatestBootstrapActiveServiceId(): string | null {
  return latestBootstrapActiveServiceId;
}

export function setLatestBootstrapActiveServiceId(serviceId: string | null): void {
  latestBootstrapActiveServiceId = serviceId;
}
