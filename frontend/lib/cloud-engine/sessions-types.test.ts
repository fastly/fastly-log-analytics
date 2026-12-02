import { describe, expectTypeOf, it } from "vitest";

import type { Schema } from "@/types/api";
import type {
  CloudSessionExtensions,
  CloudSessionsResponseExtensions,
  SessionSummaryRow,
  SessionsListEnvelopeOverrides,
  SessionsListResponse,
} from "./sessions";

type ExtraKeys<T, TGenerated> = Exclude<keyof T, keyof TGenerated>;

describe("Cloud session response type parity", () => {
  it("limits Cloud session rows to the named streaming extension", () => {
    expectTypeOf<keyof CloudSessionExtensions>().toEqualTypeOf<"streaming_reqs">();
    expectTypeOf<
      ExtraKeys<SessionSummaryRow, Schema<"Session">>
    >().toEqualTypeOf<keyof CloudSessionExtensions>();
  });

  it("limits Cloud session responses to the named extensions", () => {
    expectTypeOf<keyof CloudSessionsResponseExtensions>().toEqualTypeOf<"raw_window" | "total_scope">();
    expectTypeOf<
      ExtraKeys<SessionsListResponse, Schema<"SessionsResponse">>
    >().toEqualTypeOf<keyof CloudSessionsResponseExtensions>();
  });

  it("keeps the successful envelope overrides explicit", () => {
    expectTypeOf<keyof SessionsListEnvelopeOverrides>().toEqualTypeOf<
      "sessions" | "_is_cached" | "_section_timings"
    >();
  });
});
