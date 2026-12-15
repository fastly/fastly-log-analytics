export class ManifestRequestError extends Error {
  constructor(
    public readonly status: number,
    public readonly code?: string,
  ) {
    super(`Request failed (${status})${code ? `: ${code}` : ""}`);
    this.name = "ManifestRequestError";
  }
}

export function isCatalogHeadBehindError(error: unknown): error is ManifestRequestError {
  return error instanceof ManifestRequestError &&
    error.status === 503 && error.code === "catalog_head_behind";
}
