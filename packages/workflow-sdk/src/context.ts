import { Buffer } from 'node:buffer';
import { createHash } from 'node:crypto';
import { constants } from 'node:fs';
import { open } from 'node:fs/promises';
import { basename, resolve } from 'node:path';

import { OperationEvents } from './events.js';
import { isRecord, RESULT_BYTES, WorkflowError, wireJson } from './json.js';
import {
  interrupted,
  jsonRequest,
  segment,
  WorkflowTransport,
  type WorkflowEnvironment,
} from './transport.js';
import type {
  AttachmentRef,
  JsonObject,
  JsonValue,
  StepContext,
  ThreadPost,
  WorkflowContext,
} from './types.js';

const MAX_BLOB_BYTES = 50 * 1024 * 1024;

type Checkpoint = { readonly status: 'completed' | 'failed'; readonly json: string };

export class WorkflowSession {
  readonly transport: WorkflowTransport;
  readonly #env: WorkflowEnvironment;
  readonly #attempt: AbortController;
  readonly #events: OperationEvents;
  readonly #checkpoints = new Map<string, Checkpoint>();
  readonly #active = new Set<string>();
  readonly #logs = new Set<Promise<void>>();
  #logError: { readonly error: unknown } | undefined;

  constructor(env: WorkflowEnvironment, attempt: AbortController) {
    this.#env = env;
    this.#attempt = attempt;
    this.transport = new WorkflowTransport(env, attempt.signal);
    this.#events = new OperationEvents(this.transport, attempt.signal);
  }

  async load<T extends JsonValue>(): Promise<T> {
    const { runPath } = this.transport;
    const run: unknown = await this.transport.readJson(runPath);
    if (
      !isRecord(run) ||
      run.run_id !== this.#env.runId ||
      run.state !== 'running' ||
      !Object.hasOwn(run, 'params')
    ) {
      throw new WorkflowError('workflow_interrupted', 'The workflow attempt is not active', {
        interruption: true,
      });
    }

    let after: string | undefined;
    do {
      const query = after === undefined ? '' : `?after=${encodeURIComponent(after)}`;
      const page: unknown = await this.transport.readJson(`${runPath}/steps${query}`);
      if (!isRecord(page) || !Array.isArray(page.items)) {
        throw invalidCheckpoint();
      }
      let last = after;
      for (const checkpoint of page.items as unknown[]) {
        if (
          !isRecord(checkpoint) ||
          typeof checkpoint.step_key !== 'string' ||
          !validKey(checkpoint.step_key) ||
          (last !== undefined && checkpoint.step_key <= last) ||
          (checkpoint.status !== 'completed' && checkpoint.status !== 'failed') ||
          !Object.hasOwn(checkpoint, 'result_json')
        ) {
          throw invalidCheckpoint();
        }
        last = checkpoint.step_key;
        this.#checkpoints.set(last, {
          status: checkpoint.status,
          json: JSON.stringify(checkpoint.result_json),
        });
      }
      if (
        page.next_after !== undefined &&
        (page.next_after !== last || page.next_after === after)
      ) {
        throw invalidCheckpoint();
      }
      after = page.next_after as string | undefined;
    } while (after !== undefined);
    return run.params as T;
  }

  context(): WorkflowContext {
    return Object.freeze({
      runId: this.#env.runId,
      cwd: this.#env.cwd,
      signal: this.#attempt.signal,
      step: <T extends JsonValue>(key: string, fn: (step: StepContext) => Promise<T>) =>
        this.#step(key, fn),
      log: (message: string, data?: JsonObject) => this.#log(message, data),
    });
  }

  async flushLogs(): Promise<void> {
    await Promise.all(this.#logs);
    if (this.#logError) {
      throw this.#logError.error;
    }
  }

  describe(error: unknown): { readonly code: string; readonly message: string } {
    const code = error instanceof WorkflowError ? error.code : 'workflow_failed';
    const message =
      error instanceof Error ? error.message : typeof error === 'string' ? error : code;
    return {
      code: errorExcerpt(this.transport.redact(code), 128),
      message: errorExcerpt(this.transport.redact(message), 1024),
    };
  }

  async #step<T extends JsonValue>(key: string, fn: (step: StepContext) => Promise<T>): Promise<T> {
    this.#attempt.signal.throwIfAborted();
    if (!validKey(key)) {
      throw new WorkflowError('invalid_step_key', 'Invalid workflow step key');
    }
    if (this.#active.has(key)) {
      throw new WorkflowError('step_in_progress', `Workflow step "${key}" is already running`);
    }
    const checkpoint = this.#checkpoints.get(key);
    if (checkpoint) {
      const result = JSON.parse(checkpoint.json) as T;
      if (checkpoint.status === 'completed') {
        return result;
      }
      throw savedFailure(result);
    }

    const path = `${this.transport.runPath}/steps`;
    const jsonKey = JSON.stringify(key);
    this.#active.add(key);
    let open = true;
    try {
      await this.transport.post(path, { phase: 'started', step_key: key });
      let json: string;
      try {
        const value = await fn(this.#stepContext(key, () => open));
        this.#attempt.signal.throwIfAborted();
        json = wireJson(value, RESULT_BYTES);
      } catch (error) {
        if (this.#attempt.signal.aborted || interrupted(error)) {
          throw error;
        }
        const failure = wireJson(this.describe(error));
        await this.#checkpoint(path, key, jsonKey, 'failed', failure);
        throw error;
      } finally {
        open = false;
      }
      await this.#checkpoint(path, key, jsonKey, 'completed', json);
      return JSON.parse(json) as T;
    } catch (error) {
      if (interrupted(error)) {
        this.#attempt.abort(error);
      }
      throw error;
    } finally {
      this.#active.delete(key);
    }
  }

  async #checkpoint(
    path: string,
    key: string,
    jsonKey: string,
    status: Checkpoint['status'],
    json: string,
  ): Promise<void> {
    await this.transport.postJson(
      path,
      `{"phase":"${status}","step_key":${jsonKey},"result_json":${json}}`,
    );
    this.#checkpoints.set(key, { status, json });
  }

  #stepContext(stepKey: string, isOpen: () => boolean): StepContext {
    const { runId, cwd } = this.#env;
    const { runPath } = this.transport;
    const checkScope = (): void => {
      this.#attempt.signal.throwIfAborted();
      if (!isOpen()) {
        throw new WorkflowError('step_closed', 'The workflow step has already finished');
      }
    };
    let ordinal = 0;
    const nextKey = (): string => {
      checkScope();
      if (ordinal > 0xffffffff) {
        throw new WorkflowError('step_effect_limit', 'The workflow step ran too many effects');
      }
      return createHash('sha256')
        .update(JSON.stringify(['cooplet.workflow.step.v1', runId, stepKey, ordinal++]))
        .digest('hex');
    };
    const mutate = async <T>(
      path: string,
      body: JsonValue,
      method: 'POST' | 'PUT' = 'POST',
    ): Promise<T> => {
      const key = nextKey();
      return this.#effect(path, jsonRequest(wireJson(body), key, method));
    };
    const agent = (id: string): string => `${runPath}/agents/${segment(id)}`;
    const thread = (id: string): string => `${runPath}/threads/${segment(id)}`;

    const context: StepContext = {
      runId,
      stepKey,
      cwd,
      signal: this.#attempt.signal,
      agents: {
        runOnce: (opts) => mutate('/v1/agents/run-once', opts),
        spawn: (opts) => mutate(`${runPath}/agents`, opts),
        run: (id, prompt, opts) => mutate(`${agent(id)}/run`, { ...opts, prompt }),
        send: (id, prompt, opts) => mutate(`${agent(id)}/send`, { ...opts, prompt }),
        stop: async (id) => {
          await mutate(`${agent(id)}/stop`, {});
        },
      },
      threads: {
        create: (opts) => mutate(`${runPath}/threads`, opts),
        post: (id, body, opts) => mutate(`${thread(id)}/posts`, { ...opts, body }),
        read: async (id, opts) => {
          checkScope();
          const params = new URLSearchParams();
          if (opts?.since !== undefined) {
            params.set('since_seq', String(opts.since));
          }
          if (opts?.limit !== undefined) {
            params.set('limit', String(opts.limit));
          }
          const query = params.size === 0 ? '' : `?${params.toString()}`;
          try {
            const { posts } = await this.transport.readJson<{ posts: readonly ThreadPost[] }>(
              `${thread(id)}/posts${query}`,
            );
            return posts;
          } catch (error) {
            if (interrupted(error)) {
              this.#attempt.abort(error);
            }
            throw error;
          }
        },
        pin: (id, pinKey, valueJson, opts) =>
          mutate(
            `${thread(id)}/pins/${segment(pinKey)}`,
            { ...opts, value_json: valueJson },
            'PUT',
          ),
      },
      ask: (question) => mutate(`${runPath}/ask`, question),
      blobs: {
        putBytes: async (bytes, opts) => {
          const key = nextKey();
          checkBlobSize(bytes.byteLength);
          return this.#putBlob(Uint8Array.from(bytes), opts.name, opts.mime_type, key);
        },
        putFile: async (path, opts) => {
          const key = nextKey();
          const bytes = await readBlob(resolve(cwd, path), this.#attempt.signal);
          checkScope();
          return this.#putBlob(
            bytes,
            opts?.name ?? basename(path),
            opts?.mime_type ?? 'application/octet-stream',
            key,
          );
        },
      },
      log: (message, data) => {
        checkScope();
        this.#log(message, data);
      },
    };
    Object.freeze(context.agents);
    Object.freeze(context.threads);
    Object.freeze(context.blobs);
    return Object.freeze(context);
  }

  async #effect<T>(path: string, request: RequestInit): Promise<T> {
    try {
      const { status, value } = await this.transport.effect(path, request);
      if (status === 202) {
        if (!isRecord(value) || typeof value.operation_id !== 'string') {
          throw new WorkflowError('workflow_protocol', 'The pending operation has no receipt ID', {
            interruption: true,
          });
        }
        return await this.#events.wait<T>(value.operation_id);
      }
      return value as T;
    } catch (error) {
      if (interrupted(error)) {
        this.#attempt.abort(error);
      }
      throw error;
    }
  }

  #putBlob(
    bytes: Uint8Array<ArrayBuffer>,
    name: string,
    mime: string,
    key: string,
  ): Promise<AttachmentRef> {
    return this.#effect('/v1/blobs', {
      method: 'POST',
      body: bytes,
      headers: {
        'Content-Type': mime,
        'Idempotency-Key': key,
        'X-Cooplet-Filename': encodeURIComponent(name),
        'X-Cooplet-SHA256': createHash('sha256').update(bytes).digest('hex'),
      },
    });
  }

  #log(message: string, data?: JsonObject): void {
    this.#attempt.signal.throwIfAborted();
    const suffix = data === undefined ? '' : ` ${wireJson(data, RESULT_BYTES)}`;
    const json = wireJson({ level: 'info', message: this.transport.redact(message + suffix) });
    const pending = this.transport
      .postJson(`${this.transport.runPath}/logs`, json)
      .catch((error: unknown) => {
        this.#logError ??= { error };
        if (interrupted(error)) {
          this.#attempt.abort(error);
        }
      })
      .finally(() => {
        this.#logs.delete(pending);
      });
    this.#logs.add(pending);
  }
}

function errorExcerpt(value: string, limit: number): string {
  return Array.from(value.replace(/[\uD800-\uDFFF]/gu, '\uFFFD'))
    .slice(0, limit)
    .join('');
}

function validKey(key: string): boolean {
  return (
    typeof key === 'string' && key.length > 0 && key.length <= 128 && !/[^A-Za-z0-9._:-]/u.test(key)
  );
}

function invalidCheckpoint(): WorkflowError {
  return new WorkflowError(
    'workflow_protocol',
    'The Node returned an invalid workflow checkpoint',
    {
      interruption: true,
    },
  );
}

function savedFailure(value: unknown): WorkflowError {
  if (isRecord(value) && typeof value.code === 'string' && typeof value.message === 'string') {
    return new WorkflowError(value.code, value.message);
  }
  return new WorkflowError('step_failed', 'This workflow step failed in a previous attempt');
}

function checkBlobSize(bytes: number): void {
  if (bytes > MAX_BLOB_BYTES) {
    throw new WorkflowError('blob_too_large', 'The workflow attachment exceeds 50 MiB');
  }
}

async function readBlob(path: string, signal: AbortSignal): Promise<Uint8Array<ArrayBuffer>> {
  signal.throwIfAborted();
  const file = await open(path, constants.O_RDONLY | constants.O_NONBLOCK);
  try {
    const stats = await file.stat();
    if (!stats.isFile()) {
      throw new WorkflowError(
        'invalid_attachment',
        'The workflow attachment must be a regular file',
      );
    }
    checkBlobSize(stats.size);
    const chunks: Uint8Array<ArrayBuffer>[] = [];
    let length = 0;
    for (;;) {
      signal.throwIfAborted();
      const { buffer, bytesRead } = await file.read({ buffer: new Uint8Array(64 * 1024) });
      if (!bytesRead) {
        break;
      }
      length += bytesRead;
      checkBlobSize(length);
      chunks.push(buffer.subarray(0, bytesRead));
    }
    const bytes = Buffer.concat(chunks, length);
    return new Uint8Array(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  } finally {
    await file.close();
  }
}
