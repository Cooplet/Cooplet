import { isRecord, WorkflowError, wireJson } from './json.js';

export class ConnectionError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'ConnectionError';
  }
}

export function interrupted(error: unknown): boolean {
  return error instanceof ConnectionError || (error instanceof WorkflowError && error.interruption);
}

export function apiProblem(body: unknown, status?: number): WorkflowError {
  const code = isRecord(body) && typeof body.code === 'string' ? body.code : 'workflow_http_error';
  const message =
    isRecord(body) && typeof body.detail === 'string'
      ? body.detail
      : 'The Node rejected the request';
  return new WorkflowError(code, message, {
    ...(status !== undefined ? { status } : {}),
    interruption: status === 401 || code === 'delivery_unknown' || code === 'operation_in_progress',
  });
}

export function asInterruption(error: unknown): unknown {
  if (error instanceof WorkflowError && !error.interruption) {
    return new WorkflowError(error.code, error.message, {
      ...(error.status !== undefined ? { status: error.status } : {}),
      interruption: true,
    });
  }
  return error;
}

export function segment(value: string): string {
  if (value === '' || value === '.' || value === '..') {
    throw new WorkflowError('invalid_request', 'Invalid resource identifier');
  }
  return encodeURIComponent(value);
}

export type WorkflowEnvironment = {
  readonly endpoint: string;
  readonly token: string;
  readonly runId: string;
  readonly cwd: string;
};

export class WorkflowTransport {
  readonly runPath: string;
  readonly #env: WorkflowEnvironment;
  readonly #signal: AbortSignal;

  constructor(env: WorkflowEnvironment, signal: AbortSignal) {
    this.#env = env;
    this.#signal = signal;
    this.runPath = `/v1/workflows/runs/${segment(env.runId)}`;
  }

  redact(message: string): string {
    return message.replaceAll(this.#env.token, '[redacted]');
  }

  async fetch(path: string, init: RequestInit = {}, signal?: AbortSignal): Promise<Response> {
    const requestSignal = signal ? AbortSignal.any([signal, this.#signal]) : this.#signal;
    requestSignal.throwIfAborted();
    const headers = new Headers(init.headers);
    headers.set('Authorization', `Bearer ${this.#env.token}`);
    try {
      return await fetch(`${this.#env.endpoint}${path}`, {
        ...init,
        headers,
        redirect: 'error',
        signal: requestSignal,
      });
    } catch {
      requestSignal.throwIfAborted();
      throw new ConnectionError('Connection to the workflow Node was interrupted');
    }
  }

  async readJson<T>(path: string): Promise<T> {
    return (await this.readResponse(await this.fetch(path))) as T;
  }

  async post(path: string, value: unknown): Promise<void> {
    await this.postJson(path, wireJson(value));
  }

  async postJson(path: string, json: string): Promise<void> {
    const response = await this.fetch(path, jsonRequest(json));
    if (!response.ok) {
      try {
        await this.readResponse(response);
      } catch (error) {
        // A failed journal write cannot establish a business outcome.
        if (response.status >= 500 || response.status === 429) {
          throw asInterruption(error);
        }
        throw error;
      }
    } else {
      await response.body?.cancel().catch(() => undefined);
    }
  }

  async effect(path: string, init: RequestInit): Promise<{ status: number; value: unknown }> {
    try {
      return await this.#effectOnce(path, init);
    } catch (error) {
      if (!(error instanceof ConnectionError)) {
        throw error;
      }
      // A second request carries exactly the same bytes and idempotency key.
      return this.#effectOnce(path, init);
    }
  }

  async #effectOnce(path: string, init: RequestInit): Promise<{ status: number; value: unknown }> {
    const response = await this.fetch(path, init);
    const key = response.status === 500 ? new Headers(init.headers).get('Idempotency-Key') : null;
    return { status: response.status, value: await this.readResponse(response, key) };
  }

  async readResponse(response: Response, effectKey?: string | null): Promise<unknown> {
    if (response.status === 204) {
      return null;
    }
    const contentType = response.headers.get('Content-Type')?.split(';', 1)[0];
    let body: unknown;
    try {
      body = await response.json();
    } catch {
      if (response.status === 401) {
        throw apiProblem(null, response.status);
      }
      throw new ConnectionError('The workflow Node did not return a complete JSON response');
    }
    if (!response.ok) {
      if (contentType !== 'application/problem+json' || response.status >= 500) {
        const error = apiProblem(body, response.status);
        if (
          error.interruption ||
          (contentType === 'application/problem+json' && error.code !== 'internal_error')
        ) {
          throw error;
        }
        if (
          effectKey &&
          contentType === 'application/problem+json' &&
          isRecord(body) &&
          isRecord(body.extensions) &&
          typeof body.extensions.operation_id === 'string'
        ) {
          throw await this.#confirmedInternalError(body.extensions.operation_id, effectKey);
        }
        throw new ConnectionError('The workflow Node could not confirm the request');
      }
      throw apiProblem(body, response.status);
    }
    return body;
  }

  async #confirmedInternalError(id: string, key: string): Promise<WorkflowError> {
    // Only the scoped receipt for this exact effect can turn a 500 into a checkpoint.
    let receipt: unknown;
    try {
      const response = await this.fetch(`${this.runPath}/operations/${segment(id)}`, {
        headers: { 'Idempotency-Key': key },
      });
      receipt = await this.readResponse(response);
    } catch (error) {
      throw asInterruption(error);
    }
    if (
      isRecord(receipt) &&
      receipt.operation_id === id &&
      receipt.state === 'failed' &&
      isRecord(receipt.problem) &&
      receipt.problem.code === 'internal_error'
    ) {
      return apiProblem(receipt.problem, 500);
    }
    throw new ConnectionError('The workflow Node could not confirm the request');
  }
}

export function jsonRequest(
  json: string,
  key?: string,
  method: 'POST' | 'PUT' = 'POST',
): RequestInit {
  const headers = new Headers({ 'Content-Type': 'application/json' });
  if (key !== undefined) {
    headers.set('Idempotency-Key', key);
  }
  return { method, headers, body: json };
}
