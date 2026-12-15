import { describe, expect, it } from "vitest";

import { cloudErrorsConnected } from "./useControlRoomStream";


describe("Cloud Control Room error connection state", () => {
  it("reports HTTP failures as disconnected even after a previous successful response", () => {
    expect(cloudErrorsConnected({ isError: false, isSuccess: true, isFetching: false })).toBe(true);
    expect(cloudErrorsConnected({ isError: true, isSuccess: true, isFetching: false })).toBe(false);
    expect(cloudErrorsConnected({ isError: false, isSuccess: false, isFetching: true })).toBe(true);
  });
});
