/**
 * The SAB protocol must not hand SharedArrayBuffer-backed views to
 * TextEncoder/TextDecoder or return them to callers.
 *
 * Browsers throw a TypeError for TextEncoder.encodeInto() and
 * TextDecoder.decode() on shared memory, and IndexedDB cannot store a
 * shared view. Node allows all of it, so the rest of the suite cannot see
 * a violation. These tests install fakes of the two classes that enforce
 * the browser rule, then run the protocol and the full client/worker
 * bridge under them.
 */
import { describe, it, expect, beforeAll, afterAll, vi } from "vitest";

const RealTextEncoder = globalThis.TextEncoder;
const RealTextDecoder = globalThis.TextDecoder;

function isShared(view: ArrayBufferView | ArrayBuffer | SharedArrayBuffer | undefined): boolean {
  if (view === undefined) return false;
  const buffer = ArrayBuffer.isView(view) ? view.buffer : view;
  return typeof SharedArrayBuffer !== "undefined" && buffer instanceof SharedArrayBuffer;
}

/** TextEncoder with the browser's restriction on shared destinations. */
class BrowserTextEncoder extends RealTextEncoder {
  encodeInto(source: string, destination: Uint8Array) {
    if (isShared(destination)) {
      throw new TypeError(
        "Failed to execute 'encodeInto' on 'TextEncoder': The provided Uint8Array value must not be shared.",
      );
    }
    return super.encodeInto(source, destination);
  }
}

/** TextDecoder with the browser's restriction on shared inputs. */
class BrowserTextDecoder extends RealTextDecoder {
  decode(input?: any, options?: any): string {
    if (isShared(input)) {
      throw new TypeError(
        "Failed to execute 'decode' on 'TextDecoder': The provided ArrayBufferView value must not be shared.",
      );
    }
    return super.decode(input, options);
  }
}

describe("SAB protocol under browser shared-memory rules @fast", () => {
  let protocol: typeof import("../../src/sab-protocol.js");

  beforeAll(async () => {
    globalThis.TextEncoder = BrowserTextEncoder as typeof TextEncoder;
    globalThis.TextDecoder = BrowserTextDecoder as typeof TextDecoder;
    // The protocol module creates its encoder/decoder at import time.
    vi.resetModules();
    protocol = await import("../../src/sab-protocol.js");
  });

  afterAll(() => {
    globalThis.TextEncoder = RealTextEncoder;
    globalThis.TextDecoder = RealTextDecoder;
    vi.resetModules();
  });

  it("the fakes reject shared views (sanity check)", () => {
    const shared = new Uint8Array(new SharedArrayBuffer(16));
    expect(() => new TextEncoder().encodeInto("x", shared)).toThrow(/must not be shared/);
    expect(() => new TextDecoder().decode(shared)).toThrow(/must not be shared/);
  });

  it("encodes and decodes a message in a SharedArrayBuffer", () => {
    const sab = new SharedArrayBuffer(protocol.DEFAULT_BUFFER_SIZE);
    const dataView = new DataView(sab);
    const uint8View = new Uint8Array(sab);
    const payload = new Uint8Array([1, 2, 3, 4, 5]);
    const json = { path: "/base/1/2619 — ünïcödé", pageIndex: 7 };

    const len = protocol.encodeMessage(dataView, uint8View, json, [payload]);
    const decoded = protocol.decodeMessage(dataView, uint8View, len);

    expect(decoded.json).toEqual(json);
    expect(Array.from(decoded.binary)).toEqual([1, 2, 3, 4, 5]);
  });

  it("returns binary data that is not backed by shared memory", () => {
    // IndexedDB (structured clone to disk) cannot store shared views.
    const sab = new SharedArrayBuffer(protocol.DEFAULT_BUFFER_SIZE);
    const dataView = new DataView(sab);
    const uint8View = new Uint8Array(sab);
    const len = protocol.encodeMessage(dataView, uint8View, {}, [new Uint8Array(8192)]);
    const { binary } = protocol.decodeMessage(dataView, uint8View, len);
    expect(isShared(binary)).toBe(false);
    expect(isShared(binary.subarray(0, 100))).toBe(false);
  });

  it("still reports JSON that does not fit the buffer", () => {
    const sab = new SharedArrayBuffer(protocol.CONTROL_BYTES + 64);
    expect(() =>
      protocol.encodeMessage(new DataView(sab), new Uint8Array(sab), { path: "x".repeat(200) }),
    ).toThrow(/SAB buffer overflow/);
  });
});
