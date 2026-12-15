/** A listed file whose object the server no longer has (HTTP 404). */
export class MissingCloudFileError extends Error {
  constructor(readonly key: string) {
    super(`File ${key} is listed but missing (404)`);
    this.name = "MissingCloudFileError";
  }
}

export function assertStrongFileRevision(file: { key: string; etag?: string }): void {
  // RFC 9110 §8.8.3: a single quoted opaque tag, never a wildcard or list.
  if (file.etag !== undefined && (typeof file.etag !== "string" || !/^"[\x21\x23-\x7e\x80-\xff]*"$/.test(file.etag))) {
    throw new Error(`Immutable file identity requires a strong ETag: ${file.key}`);
  }
}
