import { describe, expect, it } from "vitest";
import { abortError } from "./abort";

describe("abortError", () => {
  it.each([
    [undefined, "The operation was aborted."],
    ["Aborted", "Aborted"],
  ])("builds a fresh AbortError DOMException for %s", (message, expected) => {
    const error = abortError(message);
    expect(error).toBeInstanceOf(DOMException);
    expect(error.name).toBe("AbortError");
    expect(error.message).toBe(expected);
    expect(abortError(message)).not.toBe(error);
  });
});
