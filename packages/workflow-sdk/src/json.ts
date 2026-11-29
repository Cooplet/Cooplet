import { Buffer } from 'node:buffer';

import type { JsonValue } from './types.js';

export const RESULT_BYTES: number = 3 * 1024 * 1024;

export class WorkflowError extends Error {
  readonly code: string;
  readonly status: number | undefined;
  readonly interruption: boolean;

  constructor(
    code: string,
    message: string,
    options: { readonly status?: number; readonly interruption?: boolean } = {},
  ) {
    super(message);
    this.name = 'WorkflowError';
    this.code = code;
    this.status = options.status;
    this.interruption = options.interruption ?? false;
  }
}

export function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

export function wireJson(value: unknown, maxBytes?: number): string {
  const json = JSON.stringify(jsonValue(value, new WeakSet(), 0));
  if (maxBytes !== undefined && Buffer.byteLength(json) > maxBytes) {
    throw new WorkflowError('result_too_large', 'The workflow value exceeds the JSON size limit');
  }
  return json;
}

function jsonValue(value: unknown, ancestors: WeakSet<object>, depth: number): JsonValue {
  if (value === null || typeof value === 'boolean') {
    return value;
  }
  if (typeof value === 'string') {
    return validateString(value);
  }
  if (typeof value === 'number' && Number.isFinite(value)) {
    return value;
  }
  if (typeof value !== 'object' || depth > 120 || ancestors.has(value)) {
    throw new WorkflowError('invalid_json', 'Expected a finite, acyclic JSON value');
  }
  ancestors.add(value);
  try {
    if (Array.isArray(value)) {
      return Array.from(value as unknown[], (item) => jsonValue(item, ancestors, depth + 1));
    }
    if (
      Object.getPrototypeOf(value) !== null &&
      Object.getPrototypeOf(value) !== Object.prototype
    ) {
      throw new WorkflowError('invalid_json', 'Expected a plain JSON object');
    }
    return Object.fromEntries(
      Object.entries(value)
        .filter(([, item]) => item !== undefined)
        .map(([key, item]: [string, unknown]) => [
          validateString(key),
          jsonValue(item, ancestors, depth + 1),
        ]),
    );
  } finally {
    ancestors.delete(value);
  }
}

function validateString(value: string): string {
  if (/[\uD800-\uDFFF]/u.test(value)) {
    throw new WorkflowError('invalid_json', 'JSON strings must contain valid Unicode');
  }
  return value;
}
