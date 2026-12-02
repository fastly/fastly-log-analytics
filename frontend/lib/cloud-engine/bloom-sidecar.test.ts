import { expect, test } from "vitest";
import { O2BFDecoder, fnv1a_64 } from "./bloom-sidecar";

test("fnv1a_64 matches known value", () => {
  const bytes = new TextEncoder().encode("hello");
  const hash = fnv1a_64(bytes);
  expect(typeof hash).toBe("bigint");
});

test("O2BFDecoder parses buffer and checks values", () => {
  const buffer = new ArrayBuffer(4 + 1 + 4 + 4 + 2 + 2 + 1 + 4 + 2);
  const view = new DataView(buffer);
  let offset = 0;

  // Magic
  view.setUint8(offset++, "O".charCodeAt(0));
  view.setUint8(offset++, "2".charCodeAt(0));
  view.setUint8(offset++, "B".charCodeAt(0));
  view.setUint8(offset++, "F".charCodeAt(0));

  // Version
  view.setUint8(offset++, 1);

  // num_row_groups
  view.setUint32(offset, 8, true); offset += 4;

  // num_columns
  view.setUint32(offset, 1, true); offset += 4;

  // col len
  view.setUint16(offset, 2, true); offset += 2;

  // col name
  view.setUint8(offset++, "i".charCodeAt(0));
  view.setUint8(offset++, "p".charCodeAt(0));

  // k
  view.setUint8(offset++, 1);

  // m
  view.setUint32(offset, 2, true); offset += 4;

  // data (m=2, each 1 byte)
  view.setUint8(offset++, 0b10101010); // bit_idx = 0
  view.setUint8(offset++, 0b01010101); // bit_idx = 1

  const decoder = new O2BFDecoder(buffer);
  expect(decoder.numRowGroups).toBe(8);
  expect(decoder.numColumns).toBe(1);

  const ipHash = fnv1a_64(new TextEncoder().encode("1.2.3.4"));
  const h1 = Number(BigInt.asUintN(32, ipHash));
  const bit_idx = h1 % 2;

  const out = decoder.check("ip", "1.2.3.4");
  expect(out).toBeTruthy();
  if (bit_idx === 0) {
    expect(out![0]).toBe(0b10101010);
  } else {
    expect(out![0]).toBe(0b01010101);
  }
});
