export function abortError(message = "The operation was aborted."): DOMException {
  return new DOMException(message, "AbortError");
}
