import { readFile } from 'node:fs/promises';
import { compileFunction } from 'node:vm';

import typescript from 'typescript';
import { expect, it } from 'vitest';

import type { AgentTurnResult, JsonValue } from '../src/index.js';
import { runWorkflow, type WorkflowDefinition } from '../src/worker.js';
import { empty, initial, mockNode, requestJson, runId, runPath, session } from './runner.js';

type FeatureInput = {
  task: string;
  max_fix_rounds: number;
  local_owner_member_key?: string;
};

async function referenceWorkflow(): Promise<WorkflowDefinition<FeatureInput, JsonValue>> {
  const source = await readFile(
    new URL('../../../.cooplet/workflows/feature-delivery/main.ts', import.meta.url),
    'utf8',
  );
  const js = typescript.transpileModule(source, {
    compilerOptions: {
      module: typescript.ModuleKind.CommonJS,
      target: typescript.ScriptTarget.ES2023,
      verbatimModuleSyntax: false,
    },
  });
  let workflow: WorkflowDefinition<FeatureInput, JsonValue> | undefined;
  const evaluate = compileFunction(js.outputText, ['exports', 'require'], {
    filename: 'feature-delivery/main.ts',
  }) as (exports: object, require: (specifier: unknown) => unknown) => void;
  evaluate({}, (specifier: unknown) => {
    expect(specifier).toBe('@cooplet/workflow');
    return {
      defineWorkflow: (spec: WorkflowDefinition<FeatureInput, JsonValue>) => (workflow = spec),
    };
  });
  if (!workflow) {
    throw new Error('The feature example did not define a workflow');
  }
  return workflow;
}

function completed(text: string): AgentTurnResult {
  return { status: 'completed', text };
}

function verdict(
  approved: boolean,
  summary: string,
  blockers: readonly string[] = [],
): AgentTurnResult {
  return { status: 'completed', text: summary, structured: { approved, summary, blockers } };
}

function featureNode(
  turns: readonly AgentTurnResult[],
  maxFixes: number,
  answer = 'manual',
): {
  prompts: Record<string, unknown>[];
  questions: Record<string, unknown>[];
  threadRequests: Record<string, unknown>[];
  finished: Record<string, unknown>[];
} {
  const prompts: Record<string, unknown>[] = [];
  const questions: Record<string, unknown>[] = [];
  const threadRequests: Record<string, unknown>[] = [];
  const finished: Record<string, unknown>[] = [];
  mockNode((request) => {
    const startup = initial(request, {
      task: 'Improve readiness',
      max_fix_rounds: maxFixes,
      local_owner_member_key: 'operator',
    });
    if (startup) {
      return startup;
    }
    const { pathname } = request.url;
    if (pathname === '/v1/agents/run-once') {
      const outcome = turns[prompts.length];
      prompts.push(requestJson(request));
      if (!outcome) {
        throw new Error('Unexpected turn');
      }
      return Response.json(outcome);
    }
    if (pathname === `${runPath}/threads`) {
      threadRequests.push(requestJson(request));
      return Response.json({ thread_id: 'thread' });
    }
    if (pathname === `${runPath}/threads/thread/posts`) {
      return Response.json({ seq: 1, post_id: 'post' });
    }
    if (pathname === `${runPath}/ask`) {
      questions.push(requestJson(request));
      return Response.json({ selected_option_ids: [answer] });
    }
    if (pathname === `${runPath}/finish`) {
      finished.push(requestJson(request));
    } else {
      expect(pathname).toBe(`${runPath}/steps`);
    }
    return empty();
  });
  return { prompts, questions, threadRequests, finished };
}

it('runs the reference example through the final allowed fix and returns the latest review', async () => {
  const mock = featureNode(
    [
      completed('Initial report'),
      verdict(false, 'Cannot reset the state', ['', '   ']),
      completed('Last fix report'),
      verdict(true, 'Approved after the last fix'),
    ],
    1,
  );
  await expect(runWorkflow(session(), await referenceWorkflow())).resolves.toEqual({ exitCode: 0 });
  expect(mock.prompts).toHaveLength(4);
  expect(mock.prompts[2]?.prompt).toContain('Cannot reset the state');
  expect(mock.prompts[3]?.prompt).toContain('Last fix report');
  expect(mock.prompts[3]).toHaveProperty('output_schema.required', [
    'approved',
    'summary',
    'blockers',
  ]);
  expect(mock.prompts.every((prompt) => !Object.hasOwn(prompt, 'name'))).toBe(true);
  expect(mock.questions).toEqual([]);
  expect(mock.threadRequests).toEqual([
    {
      title: 'Feature: Improve readiness',
      owner: { source: 'launch', local_member_key: 'operator' },
    },
  ]);
  expect(mock.finished).toEqual([
    {
      status: 'completed',
      result: {
        status: 'merged_ready',
        rounds_used: 1,
        thread_id: 'thread',
        summary: 'Approved after the last fix',
      },
    },
  ]);
});

it.each([
  {
    maxFixes: 0,
    turns: [completed('initial'), verdict(false, 'Initial review finding', [' '])],
    finding: 'Initial review finding',
  },
  {
    maxFixes: 1,
    turns: [
      completed('initial'),
      verdict(false, 'Initial finding'),
      completed('fix'),
      verdict(false, 'Latest finding'),
    ],
    finding: 'Latest finding',
  },
])(
  'asks about the actual remaining issue with a fix limit of $maxFixes',
  async ({ maxFixes, turns, finding }) => {
    const mock = featureNode(turns, maxFixes);
    await expect(runWorkflow(session(), await referenceWorkflow())).resolves.toEqual({
      exitCode: 0,
    });
    expect(mock.prompts).toHaveLength(turns.length);
    expect(mock.questions).toHaveLength(1);
    expect(mock.questions[0]?.prompt).toContain(finding);
    expect(mock.finished[0]).toMatchObject({
      status: 'completed',
      result: { status: 'escalated', rounds_used: maxFixes, summary: finding },
    });
  },
);

it('fails a review that gives no reason without asking or invoking a fix', async () => {
  const mock = featureNode([completed('initial'), verdict(false, ' ', ['', '  '])], 1);
  await expect(runWorkflow(session(), await referenceWorkflow())).resolves.toEqual({
    exitCode: 1,
    diagnostic: 'The review requested changes without an explanation',
  });
  expect(mock.prompts).toHaveLength(2);
  expect(mock.questions).toEqual([]);
  expect(mock.finished).toMatchObject([{ status: 'failed' }]);
});

it.each([
  { stage: 'implementation', turns: [{ status: 'failed', text: 'no' }] },
  { stage: 'review', turns: [completed('initial'), { status: 'cancelled', text: 'no' }] },
  {
    stage: 'fix',
    turns: [
      completed('initial'),
      verdict(false, 'Needs corrections'),
      { status: 'failed', text: 'no' },
    ],
  },
] satisfies Array<{ stage: string; turns: AgentTurnResult[] }>)(
  'fails when $stage does not complete',
  async ({ turns }) => {
    const mock = featureNode(turns, 1);
    await expect(runWorkflow(session(), await referenceWorkflow())).resolves.toMatchObject({
      exitCode: 1,
    });
    expect(mock.finished).toMatchObject([{ status: 'failed' }]);
    expect(mock.questions).toEqual([]);
  },
);

it('executes two overlapping reference workflows with distinct runs and independent reports', async () => {
  const secondId = 'run_00000000000000000000000001';
  const finished: unknown[] = [];
  const operations = new Set<string>();
  mockNode((request) => {
    const { pathname } = request.url;
    const variant = pathname.includes(secondId) ? 'beta' : 'alpha';
    const startup = initial(request, { task: variant, max_fix_rounds: 0 });
    if (startup) {
      return startup;
    }
    const key = request.headers.get('Idempotency-Key');
    if (key) {
      expect(operations.has(key)).toBe(false);
      operations.add(key);
    }
    if (pathname === '/v1/agents/run-once') {
      const { template_id, prompt, name, workspace_dir } = requestJson(request);
      expect([name, workspace_dir]).toEqual([undefined, undefined]);
      if (template_id === 'rust-implementer') {
        return Response.json(completed(`${prompt as string} prepared`));
      }
      const task = String(prompt).includes('beta') ? 'beta' : 'alpha';
      expect(prompt).toContain(`${task} prepared`);
      return Response.json(verdict(true, `${task} approved`));
    }
    if (pathname.endsWith('/threads')) {
      return Response.json({ thread_id: `thread-${variant}` });
    }
    if (pathname.endsWith('/posts')) {
      return Response.json({ seq: 1, post_id: 'post' });
    }
    if (pathname.endsWith('/finish')) {
      finished.push(requestJson(request));
    }
    return empty();
  });
  const definition = await referenceWorkflow();
  await expect(
    Promise.all([
      runWorkflow(session(runId, '/workspace one'), definition),
      runWorkflow(session(secondId, '/workspace two'), definition),
    ]),
  ).resolves.toEqual([{ exitCode: 0 }, { exitCode: 0 }]);
  expect(finished).toEqual(
    expect.arrayContaining([
      {
        status: 'completed',
        result: {
          status: 'merged_ready',
          rounds_used: 0,
          thread_id: 'thread-alpha',
          summary: 'alpha approved',
        },
      },
      {
        status: 'completed',
        result: {
          status: 'merged_ready',
          rounds_used: 0,
          thread_id: 'thread-beta',
          summary: 'beta approved',
        },
      },
    ]),
  );
});
