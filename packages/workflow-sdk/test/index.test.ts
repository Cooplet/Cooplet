import { createHash } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';

import { expect, it } from 'vitest';

import { RESULT_BYTES, wireJson } from '../src/json.js';
import { runWorkflow } from '../src/worker.js';
import {
  deferred,
  empty,
  eventStream,
  initial,
  mockNode,
  requestJson,
  runId,
  runPath,
  session,
  token,
} from './runner.js';

const keyA0 = '6afc5313f9f2804cbdfcc1d4f6f4f817a6fd7bd9040fb88d4526c984d780eb27';
const keyA1 = 'ec82582f573ff982291b45a582455c34d8c5c7645eb9aac30cceb4f6060b983c';
const keyB0 = 'b6579cbbbce4ac7fe1edafa0e32d9ff10895a8f83e2eb7f7972298b7fec17937';

it('isolates concurrent step contexts and retries a lost receipt with the same bytes and key', async () => {
  const firstA = deferred<void>();
  const firstB = deferred<void>();
  const received = new Map<string, string[]>();
  const seen = mockNode(async (request) => {
    if (request.url.pathname.endsWith('/steps')) {
      return request.method === 'GET' ? Response.json({ items: [] }) : empty();
    }
    expect(request.url.pathname).toBe('/v1/agents/run-once');
    const { prompt } = requestJson(request);
    if (typeof prompt !== 'string') {
      throw new Error('Expected a prompt');
    }
    const keys = received.get(prompt) ?? [];
    keys.push(request.headers.get('Idempotency-Key') ?? '');
    received.set(prompt, keys);
    if (prompt === 'A0' && keys.length === 1) {
      firstA.fulfill();
      await firstB.promise;
      throw new TypeError('Simulated loss of the response');
    }
    if (prompt === 'B0') {
      firstB.fulfill();
    }
    return Response.json({ status: 'completed', text: prompt });
  });
  const ctx = session().context();
  const a = ctx.step('a', async (step) => {
    expect(Object.isFrozen(step)).toBe(true);
    expect(Object.isFrozen(step.agents)).toBe(true);
    expect(step.stepKey).toBe('a');
    const first = await step.agents.runOnce({ prompt: 'A0' });
    const second = await step.agents.runOnce({ prompt: 'A1' });
    return [first.text, second.text];
  });
  await firstA.promise;
  const b = ctx.step('b', (step) => step.agents.runOnce({ prompt: 'B0' }));
  await expect(Promise.all([a, b])).resolves.toEqual([
    ['A0', 'A1'],
    { status: 'completed', text: 'B0' },
  ]);
  expect(Object.fromEntries(received)).toEqual({ A0: [keyA0, keyA0], A1: [keyA1], B0: [keyB0] });
  expect(
    seen.filter((req) => req.headers.get('Idempotency-Key') === keyA0).map((req) => req.body),
  ).toEqual(['{"prompt":"A0"}', '{"prompt":"A0"}']);
});

it('rejects overlapping step keys and closes a step context as soon as the callback completes', async () => {
  const held = deferred<void>();
  const entered = deferred<void>();
  let saved = false;
  const seen = mockNode((request) => {
    if (request.method === 'GET') {
      return Response.json({
        items: saved ? [{ step_key: 'part:_', status: 'completed', result_json: null }] : [],
      });
    }
    saved = requestJson(request).phase === 'completed';
    return empty();
  });
  const ctx = session().context();
  let late: (() => Promise<unknown>) | undefined;
  const first = ctx.step('part:_', async (step) => {
    late = () => step.ask({ prompt: 'Late?', mode: 'text' });
    entered.fulfill();
    await held.promise;
    return null;
  });
  await entered.promise;
  await expect(ctx.step('part:_', () => Promise.resolve('second'))).rejects.toMatchObject({
    code: 'step_in_progress',
  });
  for (const invalid of ['a/', 'a\n', 'a'.repeat(129), '', 'é']) {
    await expect(ctx.step(invalid, () => Promise.resolve(null))).rejects.toMatchObject({
      code: 'invalid_step_key',
    });
  }
  held.fulfill();
  await expect(first).resolves.toBeNull();
  await expect(ctx.step('part:_', () => Promise.resolve('second'))).resolves.toBeNull();
  await expect(late?.()).rejects.toThrow('The workflow step has already finished');
  expect(seen.filter((req) => req.method === 'POST').map(requestJson)).toEqual([
    { phase: 'started', step_key: 'part:_' },
    { phase: 'completed', step_key: 'part:_', result_json: null },
  ]);
});

it('closes the step context while the failed checkpoint is being written', async () => {
  const saving = deferred<void>();
  const release = deferred<void>();
  const seen = mockNode(async (request) => {
    if (request.method === 'GET') {
      return Response.json({ items: [] });
    }
    if (requestJson(request).phase === 'failed') {
      saving.fulfill();
      await release.promise;
    }
    return empty();
  });
  let late: (() => Promise<unknown>) | undefined;
  const step = session()
    .context()
    .step('failed', (s) => {
      late = () => s.agents.runOnce({ prompt: 'Late' });
      return Promise.reject(new Error('callback failed'));
    });
  await saving.promise;
  try {
    await expect(late?.()).rejects.toMatchObject({ code: 'step_closed' });
    expect(seen.some((req) => req.url.pathname === '/v1/agents/run-once')).toBe(false);
  } finally {
    release.fulfill();
    await expect(step).rejects.toThrow('callback failed');
  }
});

it('reads only the requested checkpoint and replays its exact result or failure', async () => {
  const seen = mockNode((request) => {
    if (request.url.pathname === runPath) {
      return Response.json({ run_id: runId, state: 'running', params: { run: 'again' } });
    }
    if (request.url.searchParams.get('key') === 'b') {
      return Response.json({
        items: [
          {
            step_key: 'b',
            status: 'failed',
            result_json: { code: 'chosen', message: 'saved failure' },
          },
        ],
      });
    }
    return Response.json({
      items: [{ step_key: 'a:0', status: 'completed', result_json: null }],
    });
  });
  const client = session();
  await expect(client.load()).resolves.toEqual({ run: 'again' });
  const shouldNotRun = (): Promise<never> =>
    Promise.reject(new Error('A saved step must not run again'));
  await expect(client.context().step('a:0', shouldNotRun)).resolves.toBeNull();
  await expect(client.context().step('b', shouldNotRun)).rejects.toMatchObject({
    code: 'chosen',
    message: 'saved failure',
  });
  expect(seen.map((request) => request.url.search)).toEqual(['', '?key=a%3A0', '?key=b']);
});

it('reads receipts after subscribing and observes notifications delivered during an older pending read', async () => {
  const firstRead = deferred<void>();
  const secondRead = deferred<void>();
  const replyToA = deferred<Response>();
  const streamOpen = deferred<ReturnType<typeof eventStream>>();
  let streamCount = 0;
  let readsA = 0;
  let readsB = 0;
  let terminalA = false;
  let terminalB = false;
  mockNode((request) => {
    const { pathname } = request.url;
    if (pathname.endsWith('/steps')) {
      return request.method === 'GET' ? Response.json({ items: [] }) : empty();
    }
    if (pathname.endsWith('/ask')) {
      return Response.json({ operation_id: requestJson(request).prompt }, { status: 202 });
    }
    if (pathname.endsWith('/events/stream')) {
      streamCount += 1;
      const stream = eventStream(request.signal);
      streamOpen.fulfill(stream);
      return stream.response();
    }
    const id = pathname.split('/').pop();
    expect(streamCount).toBe(1);
    if (id === 'A') {
      if (++readsA === 1) {
        firstRead.fulfill();
        return replyToA.promise;
      }
      expect(terminalA).toBe(true);
      return Response.json({
        state: 'succeeded',
        operation_id: 'A',
        result: { selected_option_ids: [], text: 'alpha' },
      });
    }
    if (++readsB === 1) {
      secondRead.fulfill();
    }
    return Response.json(
      terminalB
        ? { state: 'succeeded', operation_id: 'B', result: { selected_option_ids: ['second'] } }
        : { state: 'pending', operation_id: 'B' },
    );
  });

  const ctx = session().context();
  const a = ctx.step('a', (s) => s.ask({ prompt: 'A', mode: 'text' }));
  const b = ctx.step('b', (s) => s.ask({ prompt: 'B', mode: 'text' }));
  const stream = await streamOpen.promise;
  await Promise.all([firstRead.promise, secondRead.promise]);
  terminalB = true;
  stream.send({
    type: 'event',
    event: { seq: 8, kind: 'workflow.operation_finished', payload: { operation_id: 'B' } },
  });
  await expect(b).resolves.toEqual({ selected_option_ids: ['second'] });
  terminalA = true;
  stream.send({
    type: 'event',
    event: {
      seq: 9,
      kind: 'workflow.operation_finished',
      payload: { operation_id: 'A', extra: 'é' },
    },
  });
  replyToA.fulfill(Response.json({ state: 'pending', operation_id: 'A' }));
  await expect(a).resolves.toEqual({ selected_option_ids: [], text: 'alpha' });
  expect([streamCount, readsA, readsB]).toEqual([1, 2, 2]);
});

it('drops a pruned cursor and reconciles a missed completion without polling', async () => {
  const firstRead = deferred<void>();
  const streamOpen = deferred<ReturnType<typeof eventStream>>();
  const queries: string[] = [];
  let reads = 0;
  mockNode((request) => {
    const { pathname } = request.url;
    if (pathname.endsWith('/steps')) {
      return request.method === 'GET' ? Response.json({ items: [] }) : empty();
    }
    if (pathname === '/v1/agents/run-once') {
      return Response.json({ operation_id: 'lost' }, { status: 202 });
    }
    if (pathname.endsWith('/events/stream')) {
      queries.push(request.url.search);
      if (request.url.search) {
        return Response.json({ code: 'resync_required' }, { status: 410 });
      }
      const stream = eventStream(request.signal);
      if (queries.length === 1) {
        streamOpen.fulfill(stream);
      }
      return stream.response();
    }
    expect(pathname).toBe(`${runPath}/operations/lost`);
    if (++reads === 1) {
      firstRead.fulfill();
      return Response.json({ state: 'pending', operation_id: 'lost' });
    }
    expect(queries).toEqual(['', '?after=3', '']);
    return Response.json({
      state: 'succeeded',
      operation_id: 'lost',
      result: { status: 'completed', text: 'saved' },
    });
  });
  const answer = session()
    .context()
    .step('a', (s) => s.agents.runOnce({ prompt: 'Return saved' }));
  const stream = await streamOpen.promise;
  await firstRead.promise;
  stream.send({ type: 'event', event: { seq: 3, kind: 'workflow.step_started', payload: {} } });
  stream.end();
  await expect(answer).resolves.toEqual({ status: 'completed', text: 'saved' });
  expect(reads).toBe(2);
});

it.each([
  { status: 503, code: 'delivery_unknown' },
  { status: 409, code: 'operation_in_progress' },
])(
  'leaves $code without checkpoint or finish even when user code catches it',
  async ({ status, code }) => {
    const seen = mockNode((request) => {
      const startup = initial(request);
      if (startup) {
        return startup;
      }
      if (request.url.pathname.endsWith('/steps')) {
        return empty();
      }
      expect(request.url.pathname).toBe('/v1/agents/run-once');
      return Response.json(
        { code, detail: 'The native turn may have been submitted' },
        { status, headers: { 'Content-Type': 'application/problem+json' } },
      );
    });
    await expect(
      runWorkflow(session(), {
        async run(ctx) {
          return ctx.step('a', async (s) => {
            try {
              return await s.agents.runOnce({ prompt: 'Do work' });
            } catch {
              return null;
            }
          });
        },
      }),
    ).resolves.toEqual({ exitCode: 75, diagnostic: 'The native turn may have been submitted' });
    expect(seen.filter((req) => req.method === 'POST').map(requestJson)).toEqual([
      { phase: 'started', step_key: 'a' },
      { prompt: 'Do work' },
    ]);
  },
);

it('does not turn an HTTP error reading an admitted operation into a durable failure', async () => {
  const seen = mockNode((request) => {
    const startup = initial(request);
    if (startup) {
      return startup;
    }
    const path = request.url.pathname;
    if (path.endsWith('/steps')) {
      return request.method === 'GET' ? Response.json({ items: [] }) : empty();
    }
    if (path === '/v1/agents/run-once') {
      return Response.json({ operation_id: 'admitted' }, { status: 202 });
    }
    if (path.endsWith('/events/stream')) {
      return eventStream(request.signal).response();
    }
    expect(path).toBe(`${runPath}/operations/admitted`);
    return Response.json(
      { code: 'not_found', detail: 'The receipt is unavailable' },
      { status: 404, headers: { 'Content-Type': 'application/problem+json' } },
    );
  });
  await expect(
    runWorkflow(session(), {
      run: (ctx) => ctx.step('a', (s) => s.agents.runOnce({ prompt: 'Build' })),
    }),
  ).resolves.toEqual({ exitCode: 75, diagnostic: 'The receipt is unavailable' });
  expect(seen.filter((req) => req.method === 'POST').map(requestJson)).toEqual([
    { phase: 'started', step_key: 'a' },
    { prompt: 'Build' },
  ]);
});

it.each(['saved', 'no receipt', 'wrong key'])(
  'verifies a replayed internal error before checkpointing (%s)',
  async (outcome) => {
    const id = 'op_00000000000000000000000002';
    const headers = { 'Content-Type': 'application/problem+json' };
    const problem = { code: 'internal_error', detail: 'Confirmed failure opening the agent' };
    const seen = mockNode((request) => {
      const path = request.url.pathname;
      if (path.endsWith('/agents')) {
        expect(request.headers.get('Idempotency-Key')).toBe(keyA0);
        return Response.json(
          { ...problem, extensions: outcome === 'no receipt' ? {} : { operation_id: id } },
          { status: 500, headers },
        );
      }
      if (path === `${runPath}/operations/${id}`) {
        expect(request.headers.get('Idempotency-Key')).toBe(keyA0);
        return outcome === 'saved'
          ? Response.json({ operation_id: id, state: 'failed', problem })
          : Response.json(
              { code: 'not_found', detail: 'No matching receipt' },
              { status: 404, headers },
            );
      }
      return initial(request) ?? empty();
    });
    const result = await runWorkflow(session(), {
      run: (ctx) => ctx.step('a', (s) => s.agents.spawn({ client_kind: 'pi' })),
    });
    const writes = seen.filter((request) => request.method === 'POST').map(requestJson);
    if (outcome === 'saved') {
      expect(result).toEqual({ exitCode: 1, diagnostic: problem.detail });
      expect(writes).toContainEqual({
        phase: 'failed',
        step_key: 'a',
        result_json: { code: problem.code, message: problem.detail },
      });
    } else {
      expect(result.exitCode).toBe(75);
      expect(writes.some((body) => body.phase === 'failed' || body.status === 'failed')).toBe(
        false,
      );
    }
  },
);

it.each(['started', 'completed', 'failed', 'finish'])(
  'keeps the run resumable when %s cannot be recorded',
  async (phase) => {
    let refused = false;
    const seen = mockNode((request) => {
      if (request.method === 'POST' && !refused) {
        const body = requestJson(request);
        if (body.phase === phase || (phase === 'finish' && body.status === 'completed')) {
          refused = true;
          return Response.json(
            { code: 'overloaded', detail: 'Writer busy' },
            {
              status: 503,
              headers: { 'Content-Type': 'application/problem+json' },
            },
          );
        }
      }
      return initial(request) ?? empty();
    });
    await expect(
      runWorkflow(session(), {
        run: (ctx) =>
          ctx.step('saved', () =>
            phase === 'failed' ? Promise.reject(new Error('failed')) : Promise.resolve(42),
          ),
      }),
    ).resolves.toMatchObject({ exitCode: 75 });
    expect(refused).toBe(true);
    expect(seen.filter((req) => req.method === 'POST').map(requestJson)).not.toContainEqual(
      expect.objectContaining({ status: 'failed' }),
    );
  },
);

it('checks wire bytes for checkpoint and finish and records confirmed errors without leaking the token', async () => {
  const seen = mockNode((request) => initial(request) ?? empty());
  const data = 'é'.repeat(150 * 1024);
  await expect(
    runWorkflow(session(), {
      async run(ctx) {
        ctx.log(`log ${token}`, { token });
        return ctx.step('a', () => Promise.resolve({ data }));
      },
    }),
  ).resolves.toEqual({ exitCode: 0 });
  const writes = seen.filter((req) => req.method === 'POST').map(requestJson);
  expect(writes).toContainEqual({
    level: 'info',
    message: 'log [redacted] {"token":"[redacted]"}',
  });
  expect(writes).toContainEqual({ phase: 'completed', step_key: 'a', result_json: { data } });
  expect(writes).toContainEqual({ status: 'completed', result: { data } });

  await expect(
    runWorkflow(session(), {
      async run(ctx) {
        return ctx.step('b', () => Promise.resolve('"'.repeat(RESULT_BYTES / 2)));
      },
    }),
  ).resolves.toMatchObject({ exitCode: 1 });
  expect(seen.filter((req) => req.method === 'POST').map(requestJson)).toContainEqual({
    phase: 'failed',
    step_key: 'b',
    result_json: {
      code: 'result_too_large',
      message: 'The workflow value exceeds the JSON size limit',
    },
  });
});

it('rejects lossy JSON callback values before they become checkpoints', () => {
  const cyclic: { self?: unknown } = {};
  cyclic.self = cyclic;
  for (const invalid of [
    NaN,
    Infinity,
    undefined,
    cyclic,
    new Array<unknown>(1),
    '\uD800',
    new Date(0),
  ]) {
    expect(() => wireJson(invalid)).toThrow();
  }
  expect(wireJson({ optional: undefined, nested: [null, '😀'] })).toBe('{"nested":[null,"😀"]}');
});

it('uses the actual Thread and blob wire fields and does not count reads as mutations', async () => {
  const cwd = fileURLToPath(new URL('..', import.meta.url));
  const bytes = await readFile(new URL('../package.json', import.meta.url));
  const digest = createHash('sha256').update(bytes).digest('hex');
  const seen = mockNode((request) => {
    const { pathname } = request.url;
    if (pathname.endsWith('/steps')) {
      return request.method === 'GET' ? Response.json({ items: [] }) : empty();
    }
    if (pathname === '/v1/blobs') {
      expect(request.headers.get('X-Cooplet-Filename')).toBe('example%20file.json');
      expect(request.headers.get('X-Cooplet-SHA256')).toBe(digest);
      expect(request.headers.get('Content-Type')).toBe('application/json');
      expect(request.body).toEqual(Uint8Array.from(bytes));
      return Response.json({
        blob_id: 'blob_receipt',
        name: 'example file.json',
        size_bytes: bytes.length,
        mime_type: 'application/json',
        sha256: digest,
      });
    }
    if (pathname.endsWith('/posts')) {
      expect(request.url.search).toBe('?since_seq=5&limit=3');
      return Response.json({ posts: [{ seq: 6, body: 'a' }] });
    }
    expect(pathname).toBe(`${runPath}/threads/thread/pins/build%3Astatus`);
    expect(request.method).toBe('PUT');
    expect(requestJson(request)).toEqual({
      post_id: 'post',
      expected_version: 2,
      value_json: { passed: true },
    });
    return Response.json({ version: 3 });
  });
  const result = await session(runId, cwd)
    .context()
    .step('a', async (s) => {
      const attachment = await s.blobs.putFile('package.json', {
        name: 'example file.json',
        mime_type: 'application/json',
      });
      const posts = await s.threads.read('thread', { since: 5, limit: 3 });
      const pin = await s.threads.pin(
        'thread',
        'build:status',
        { passed: true },
        {
          post_id: 'post',
          expected_version: 2,
        },
      );
      return { attachment, posts, pin };
    });
  expect(result).toMatchObject({
    attachment: { sha256: digest },
    posts: [{ seq: 6 }],
    pin: { version: 3 },
  });
  expect(
    seen
      .filter((req) => req.headers.has('Idempotency-Key'))
      .map((req) => req.headers.get('Idempotency-Key')),
  ).toEqual([keyA0, keyA1]);
});
