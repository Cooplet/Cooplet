import { setTimeout as delay } from 'node:timers/promises';

import { isRecord, WorkflowError } from './json.js';
import { apiProblem, ConnectionError, segment, type WorkflowTransport } from './transport.js';

type PendingOperation = {
  readonly waiters: Array<{ resolve(value: unknown): void; reject(error: unknown): void }>;
  checking: boolean;
  dirty: boolean;
};

export class OperationEvents {
  readonly #transport: WorkflowTransport;
  readonly #signal: AbortSignal;
  readonly #pending = new Map<string, PendingOperation>();
  #stream: AbortController | undefined;
  #listening = false;
  #connected = false;
  #cursor: number | undefined;

  constructor(transport: WorkflowTransport, signal: AbortSignal) {
    this.#transport = transport;
    this.#signal = signal;
    signal.addEventListener('abort', () => this.#rejectAll(signal.reason), { once: true });
  }

  wait<T>(operationId: string): Promise<T> {
    this.#signal.throwIfAborted();
    return new Promise<T>((resolve, reject) => {
      const waiter = { resolve: (value: unknown) => resolve(value as T), reject };
      const pending = this.#pending.get(operationId);
      if (pending) {
        pending.waiters.push(waiter);
        return;
      }
      const operation = { waiters: [waiter], checking: false, dirty: false };
      this.#pending.set(operationId, operation);
      // Register before checking the receipt. A completion can arrive at any time.
      if (this.#connected) {
        this.#refresh(operationId, operation);
      }
      this.#listen();
    });
  }

  #listen(): void {
    if (this.#listening || this.#pending.size === 0 || this.#signal.aborted) {
      return;
    }
    this.#listening = true;
    void this.#listenForEvents()
      .catch((error: unknown) => this.#rejectAll(uncertainRead(error)))
      .finally(() => {
        this.#listening = false;
        this.#listen();
      });
  }

  async #listenForEvents(): Promise<void> {
    let retryDelay = 100;
    while (this.#pending.size && !this.#signal.aborted) {
      const stream = new AbortController();
      this.#stream = stream;
      let resync = false;
      try {
        const query = this.#cursor === undefined ? '' : `?after=${this.#cursor}`;
        const response = await this.#transport.fetch(
          `${this.#transport.runPath}/events/stream${query}`,
          { headers: { Accept: 'application/x-ndjson' } },
          stream.signal,
        );
        if (response.status === 410) {
          await response.body?.cancel();
          this.#cursor = undefined;
          resync = query !== '';
        } else {
          if (!response.ok) {
            await this.#transport.readResponse(response);
          }
          if (!response.body) {
            throw protocolError('The operation event stream has no body');
          }
          this.#connected = true;
          this.#refreshAll();
          for await (const frame of decodeFrames(response.body)) {
            retryDelay = 100;
            if (this.#acceptFrame(frame)) {
              this.#cursor = undefined;
              resync = query !== '';
              break;
            }
          }
        }
      } catch (error) {
        if (this.#signal.aborted) {
          return;
        }
        if (!(error instanceof ConnectionError) && !stream.signal.aborted) {
          throw error;
        }
      } finally {
        this.#connected = false;
        this.#stream = undefined;
        stream.abort();
      }
      if (this.#pending.size && !resync) {
        await delay(retryDelay, undefined, { signal: this.#signal });
        retryDelay = Math.min(retryDelay * 2, 2000);
      }
    }
  }

  #acceptFrame(frame: unknown): boolean {
    if (!isRecord(frame)) {
      throw protocolError('Invalid event stream frame');
    }
    if (frame.type === 'ping') {
      return false;
    }
    if (frame.type === 'resync_required') {
      return true;
    }
    if (frame.type !== 'event' || !isRecord(frame.event)) {
      throw protocolError('Invalid event stream frame');
    }
    const { seq, kind, payload } = frame.event;
    if (typeof seq !== 'number' || !Number.isSafeInteger(seq) || seq < 1) {
      throw protocolError('Invalid event sequence number');
    }
    this.#cursor = seq;
    if (kind === 'workflow.operation_finished' && isRecord(payload)) {
      const { operation_id } = payload;
      if (typeof operation_id !== 'string') {
        throw protocolError('Invalid operation event');
      }
      const operation = this.#pending.get(operation_id);
      if (operation) {
        this.#refresh(operation_id, operation);
      }
    }
    return false;
  }

  #refreshAll(): void {
    for (const [id, operation] of this.#pending) {
      this.#refresh(id, operation);
    }
  }

  #refresh(id: string, operation: PendingOperation): void {
    operation.dirty = true;
    if (operation.checking) {
      return;
    }
    operation.checking = true;
    void this.#readReceipt(id, operation)
      .catch((error: unknown) => {
        if (error instanceof ConnectionError) {
          // Reopen the stream and reconcile outstanding receipts after subscribing.
          if (this.#pending.get(id) === operation) {
            this.#stream?.abort();
          }
        } else {
          this.#finish(id, operation);
          for (const waiter of operation.waiters) {
            waiter.reject(error);
          }
        }
      })
      .finally(() => {
        operation.checking = false;
        if (operation.dirty && this.#connected && this.#pending.get(id) === operation) {
          this.#refresh(id, operation);
        }
      });
  }

  async #readReceipt(id: string, operation: PendingOperation): Promise<void> {
    while (operation.dirty && this.#pending.get(id) === operation) {
      operation.dirty = false;
      const path = `${this.#transport.runPath}/operations/${segment(id)}`;
      const value = await this.#transport.readJson<unknown>(path).catch((error: unknown) => {
        throw uncertainRead(error);
      });
      if (!isRecord(value) || value.operation_id !== id) {
        throw protocolError('The operation receipt does not match the pending request');
      }
      if (value.state === 'pending') {
        continue;
      }
      if (value.state === 'succeeded' && Object.hasOwn(value, 'result')) {
        this.#finish(id, operation);
        for (const waiter of operation.waiters) {
          waiter.resolve(value.result);
        }
        return;
      }
      if (value.state === 'failed') {
        throw apiProblem(value.problem);
      }
      if (value.state === 'unknown') {
        const message =
          isRecord(value.problem) && typeof value.problem.detail === 'string'
            ? value.problem.detail
            : 'The operation outcome is unknown';
        throw new WorkflowError('delivery_unknown', message, { interruption: true });
      }
      throw protocolError('Invalid operation receipt');
    }
  }

  #finish(id: string, operation: PendingOperation): void {
    if (this.#pending.get(id) === operation) {
      this.#pending.delete(id);
    }
    if (this.#pending.size === 0) {
      this.#stream?.abort();
    }
  }

  #rejectAll(error: unknown): void {
    for (const operation of this.#pending.values()) {
      for (const waiter of operation.waiters) {
        waiter.reject(error);
      }
    }
    this.#pending.clear();
    this.#stream?.abort();
  }
}

function uncertainRead(error: unknown): unknown {
  // An HTTP failure to read a receipt cannot establish the outcome of an admitted effect.
  if (error instanceof WorkflowError && !error.interruption) {
    return new WorkflowError(error.code, error.message, {
      ...(error.status !== undefined ? { status: error.status } : {}),
      interruption: true,
    });
  }
  return error;
}

function protocolError(message: string): WorkflowError {
  return new WorkflowError('workflow_protocol', message, { interruption: true });
}

async function* decodeFrames(stream: ReadableStream<Uint8Array>): AsyncGenerator<unknown> {
  const reader = stream.getReader();
  const decoder = new TextDecoder('utf-8', { fatal: true });
  let remaining = '';
  try {
    while (true) {
      const { done, value } = await reader.read().catch(() => {
        throw new ConnectionError('The workflow event stream was interrupted');
      });
      if (done) {
        return;
      }
      const lines = (remaining + decoder.decode(value, { stream: true })).split('\n');
      remaining = lines.pop() ?? '';
      for (const line of lines) {
        if (line.trim()) {
          yield JSON.parse(line) as unknown;
        }
      }
    }
  } catch (error) {
    if (error instanceof ConnectionError) {
      throw error;
    }
    throw protocolError('The Node returned invalid NDJSON in the operation event stream');
  } finally {
    await reader.cancel().catch(() => undefined);
    reader.releaseLock();
  }
}
