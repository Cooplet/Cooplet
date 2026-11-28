import { readFile } from 'node:fs/promises';

import { expect, it } from 'vitest';

import type {
  AgentTurnResult,
  AnswerPayload,
  AttachmentRef,
  DeliveryReceipt,
  JsonValue,
  QuestionPayload,
  ThreadPost,
} from '../src/index.js';
import { deferred, empty, eventStream, mockNode, requestJson, runPath, session } from './runner.js';

type WireFixture = {
  readonly attachment: AttachmentRef;
  readonly send_receipts: readonly [DeliveryReceipt, DeliveryReceipt];
  readonly posts: readonly [
    ThreadPost & { question: QuestionPayload },
    ThreadPost & { answer: AnswerPayload },
  ];
  readonly turn_results: readonly [
    AgentTurnResult<{ readonly files: readonly string[] }>,
    AgentTurnResult,
  ];
  readonly pin: {
    readonly value_json: JsonValue;
    readonly post_id: string;
    readonly expected_version: number;
  };
  readonly operation: { readonly operation_id: string; readonly result: AgentTurnResult };
  readonly event: unknown;
  readonly step_key: string;
  readonly first_effect_key: string;
};

it('uses Rust wire fixtures as ordinary JSON values in checkpoints', async () => {
  const fixture = JSON.parse(
    await readFile(new URL('fixtures/wire.json', import.meta.url), 'utf8'),
  ) as WireFixture;
  const streamReady = deferred<ReturnType<typeof eventStream>>();
  const firstRead = deferred<void>();
  let turnCount = 0;
  let sendCount = 0;
  let operationReads = 0;
  const seen = mockNode((request) => {
    const path = request.url.pathname;
    if (path.endsWith('/steps')) {
      return request.method === 'GET' ? Response.json({ items: [] }) : empty();
    }
    if (path === '/v1/agents/run-once') {
      switch (turnCount++) {
        case 0:
          expect(request.headers.get('Idempotency-Key')).toBe(fixture.first_effect_key);
          return Response.json({ operation_id: fixture.operation.operation_id }, { status: 202 });
        default:
          return Response.json(fixture.turn_results[1]);
      }
    }
    if (path.endsWith('/events/stream')) {
      const stream = eventStream(request.signal);
      streamReady.fulfill(stream);
      return stream.response();
    }
    if (path.endsWith(`/operations/${fixture.operation.operation_id}`)) {
      if (++operationReads === 1) {
        firstRead.fulfill();
        return Response.json({ operation_id: fixture.operation.operation_id, state: 'pending' });
      }
      return Response.json(fixture.operation);
    }
    if (path.endsWith('/send')) {
      return Response.json(fixture.send_receipts[sendCount++]);
    }
    if (path.endsWith('/posts')) {
      return Response.json({ posts: fixture.posts });
    }
    if (path.endsWith('/pins/ready')) {
      expect(requestJson(request)).toEqual(fixture.pin);
      return Response.json({ version: 2 });
    }
    if (path.endsWith('/ask')) {
      expect(requestJson(request)).toEqual(fixture.posts[0].question);
      return Response.json(fixture.posts[1].answer);
    }
    expect(path).toBe('/v1/blobs');
    expect(request.headers.get('X-Cooplet-SHA256')).toBe(fixture.attachment.sha256);
    return Response.json(fixture.attachment, { status: 201 });
  });

  const result = session()
    .context()
    .step(fixture.step_key, async (step) => {
      const turn = await step.agents.runOnce<{ readonly files: readonly string[] }>({
        prompt: 'Build',
      });
      const cancelled = await step.agents.runOnce({ prompt: 'Stop' });
      const accepted = await step.agents.send('participant', 'note');
      const dispatched = await step.agents.send('participant', 'note again');
      const posts = await step.threads.read('thread');
      const answer = await step.ask(fixture.posts[0].question);
      const { value_json, ...opts } = fixture.pin;
      const pin = await step.threads.pin('thread', 'ready', value_json, opts);
      const attachment = await step.blobs.putBytes(new TextEncoder().encode('demo'), {
        name: 'demo.txt',
        mime_type: 'text/plain',
      });
      return {
        turn,
        cancelled,
        accepted,
        dispatched,
        posts,
        answer,
        pin,
        attachment,
      } satisfies JsonValue;
    });

  const stream = await streamReady.promise;
  await firstRead.promise;
  stream.send(fixture.event);
  await expect(result).resolves.toEqual({
    turn: fixture.turn_results[0],
    cancelled: fixture.turn_results[1],
    accepted: fixture.send_receipts[0],
    dispatched: fixture.send_receipts[1],
    posts: fixture.posts,
    answer: fixture.posts[1].answer,
    attachment: fixture.attachment,
    pin: { version: 2 },
  });
  expect(seen.at(-1)?.url.pathname).toBe(`${runPath}/steps`);
  expect(seen.at(-1)?.body).not.toContain('structured":null');
});

it('type-checks public DTOs against JSON and preserves removed optional fields', () => {
  const attachment = {
    blob_id: 'blob_example',
    name: 'demo.txt',
    mime_type: 'text/plain',
    size_bytes: 4,
    sha256: 'digest',
  } satisfies AttachmentRef;
  const invalid = {
    ...attachment,
    // @ts-expect-error Attachment size is a wire number.
    size_bytes: '4',
  } satisfies AttachmentRef;
  const result = { status: 'completed', text: 'plain result' } satisfies AgentTurnResult;
  const receipt = {
    operation_id: 'op_example',
    // @ts-expect-error A native turn state is not a delivery state.
    delivery_state: 'completed',
  } satisfies DeliveryReceipt;
  expect([invalid.size_bytes, receipt.delivery_state]).toEqual(['4', 'completed']);
  expect(result).not.toHaveProperty('structured');
});
