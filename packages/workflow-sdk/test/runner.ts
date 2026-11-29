import { afterEach, expect, vi } from 'vitest';

import { WorkflowSession } from '../src/context.js';
import type { JsonValue } from '../src/index.js';

export const runId = 'run_00000000000000000000000000';
export const runPath = `/v1/workflows/runs/${runId}`;
export const token = 'b'.repeat(64);

export type Incoming = {
  readonly url: URL;
  readonly method: string;
  readonly headers: Headers;
  readonly body: RequestInit['body'];
  readonly signal: AbortSignal | null | undefined;
};

export function mockNode(
  handler: (request: Incoming) => Promise<Response> | Response,
): readonly Incoming[] {
  const seen: Incoming[] = [];
  vi.stubGlobal('fetch', (input: string, init?: RequestInit) => {
    const request = {
      url: new URL(input),
      method: init?.method ?? 'GET',
      headers: new Headers(init?.headers),
      body: init?.body,
      signal: init?.signal,
    };
    expect(init?.redirect).toBe('error');
    expect(request.headers.get('Authorization')).toBe(`Bearer ${token}`);
    seen.push(request);
    return handler(request);
  });
  return seen;
}

export function session(id: string = runId, cwd: string = '/workspace'): WorkflowSession {
  return new WorkflowSession(
    { endpoint: 'http://127.0.0.1:8080', token, runId: id, cwd },
    new AbortController(),
  );
}

export function empty(): Response {
  return new Response(null, { status: 204 });
}

export function initial(request: Incoming, params: JsonValue = {}): Response | undefined {
  const { pathname } = request.url;
  const match = /^\/v1\/workflows\/runs\/(run_[^/]+)(\/steps)?$/u.exec(pathname);
  if (!match || request.method !== 'GET') {
    return undefined;
  }
  return match[2]
    ? Response.json({ items: [] })
    : Response.json({ run_id: match[1], params, state: 'running' });
}

export function requestJson(request: Incoming): Record<string, unknown> {
  if (typeof request.body !== 'string') {
    throw new Error('Expected a JSON request');
  }
  return JSON.parse(request.body) as Record<string, unknown>;
}

export function deferred<T>(): { promise: Promise<T>; fulfill(value: T): void } {
  let fulfill!: (value: T) => void;
  const promise = new Promise<T>((resolve) => {
    fulfill = resolve;
  });
  return { promise, fulfill };
}

export function eventStream(signal: Incoming['signal']): {
  response(): Response;
  send(event: unknown): void;
  end(): void;
} {
  let stream!: ReadableStreamDefaultController<Uint8Array>;
  let closed = false;
  const content = new ReadableStream<Uint8Array>({
    start(controller) {
      stream = controller;
      signal?.addEventListener(
        'abort',
        () => {
          if (!closed) {
            closed = true;
            stream.close();
          }
        },
        { once: true },
      );
    },
    cancel() {
      closed = true;
    },
  });
  return {
    response: () => new Response(content, { headers: { 'Content-Type': 'application/x-ndjson' } }),
    send(event: unknown) {
      const bytes = new TextEncoder().encode(`${JSON.stringify(event)}\n`);
      // Exercise UTF-8 decoding and NDJSON framing across chunk boundaries.
      const split = Math.floor(bytes.length / 2);
      stream.enqueue(bytes.subarray(0, split));
      stream.enqueue(bytes.subarray(split));
    },
    end() {
      closed = true;
      stream.close();
    },
  };
}

afterEach(() => {
  vi.unstubAllGlobals();
});
