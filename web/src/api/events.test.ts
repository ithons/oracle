import { afterEach, describe, expect, it, vi } from "vitest";

import { subscribeToOperation } from "./events";

afterEach(() => {
  vi.unstubAllGlobals();
  FakeEventSource.instances.length = 0;
});

describe("subscribeToOperation", () => {
  it("closes the browser stream after a terminal event", () => {
    vi.stubGlobal("EventSource", FakeEventSource);
    const onEvent = vi.fn();
    const onStateChange = vi.fn();

    subscribeToOperation("operation 1", onEvent, onStateChange);
    const source = FakeEventSource.instances[0];
    expect(source).toBeDefined();
    source?.onmessage?.(
      new MessageEvent("message", {
        data: JSON.stringify({
          sequence: 4,
          operation_id: "operation 1",
          kind: "operation.status",
          status: "succeeded",
          stage: null,
          stage_status: null,
          payload: {},
          message: null,
          created_at: "2026-07-30T20:00:00Z",
        }),
      }),
    );

    expect(onEvent).toHaveBeenCalledOnce();
    expect(source?.close).toHaveBeenCalledOnce();
    expect(onStateChange).toHaveBeenLastCalledWith("closed");
  });

  it("ignores events that omit the durable payload contract", () => {
    vi.stubGlobal("EventSource", FakeEventSource);
    const onEvent = vi.fn();

    subscribeToOperation("operation 1", onEvent, vi.fn());
    FakeEventSource.instances[0]?.onmessage?.(
      new MessageEvent("message", {
        data: JSON.stringify({
          sequence: 2,
          operation_id: "operation 1",
          kind: "operation.stage",
          status: null,
          stage: "research",
          message: "completed",
          created_at: "2026-07-30T20:00:00Z",
        }),
      }),
    );

    expect(onEvent).not.toHaveBeenCalled();
  });
});

class FakeEventSource {
  static readonly instances: FakeEventSource[] = [];

  readonly close = vi.fn();
  onopen: (() => void) | null = null;
  onmessage: ((event: MessageEvent<string>) => void) | null = null;
  onerror: (() => void) | null = null;

  constructor(readonly url: string) {
    FakeEventSource.instances.push(this);
  }
}
