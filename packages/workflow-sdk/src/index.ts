import { readFile } from 'node:fs/promises';

import { WorkflowSession } from './context.js';
import { WorkflowError } from './json.js';
import type { WorkflowEnvironment } from './transport.js';
import type { JsonValue } from './types.js';
import { INTERRUPTED_EXIT, runWorkflow, type WorkflowDefinition } from './worker.js';

export type {
  AgentRunOnceOptions,
  AgentSpawnOptions,
  AgentTurnOptions,
  AgentTurnResult,
  AnswerPayload,
  AttachmentRef,
  DeliveryReceipt,
  DeliveryState,
  JsonObject,
  JsonValue,
  QuestionOption,
  QuestionPayload,
  SpawnedAgent,
  StepContext,
  ThreadPost,
  WorkflowContext,
} from './types.js';

let defined = false;

/** Registers and starts the single workflow for this worker process. */
export function defineWorkflow<TInput extends JsonValue, TOutput extends JsonValue>(
  spec: WorkflowDefinition<TInput, TOutput>,
): void {
  if (defined) {
    throw new Error('A worker may define only one workflow');
  }
  defined = true;
  const attempt = new AbortController();
  const stop = (): void => {
    attempt.abort(
      new WorkflowError('workflow_interrupted', 'The workflow attempt was stopped', {
        interruption: true,
      }),
    );
  };
  process.once('SIGTERM', stop);
  process.once('SIGINT', stop);
  void readEnvironment(attempt.signal)
    .then(async (env) => {
      const session = new WorkflowSession(env, attempt);
      return runWorkflow(session, spec);
    })
    .then((result) => {
      process.exitCode = result.exitCode;
      if (result.diagnostic) {
        process.stderr.write(`Workflow: ${result.diagnostic}\n`);
      }
    })
    .catch(() => {
      process.exitCode = attempt.signal.aborted ? INTERRUPTED_EXIT : 1;
      process.stderr.write('Workflow: unable to read the runner configuration\n');
    })
    .finally(() => {
      process.removeListener('SIGTERM', stop);
      process.removeListener('SIGINT', stop);
      attempt.abort();
    });
}

async function readEnvironment(signal: AbortSignal): Promise<WorkflowEnvironment> {
  const {
    COOPLET_RUN_ID: runId,
    COOPLET_ENDPOINT: endpoint,
    COOPLET_RUN_TOKEN_FILE: tokenFile,
    COOPLET_CWD: cwd,
  } = process.env;
  if (
    !runId ||
    !endpoint ||
    !tokenFile ||
    !cwd ||
    !/^http:\/\/127\.0\.0\.1:[1-9][0-9]{0,4}$/u.test(endpoint)
  ) {
    throw new Error('Invalid runner configuration');
  }
  const port = Number(endpoint.slice('http://127.0.0.1:'.length));
  if (port > 65535 || endpoint !== `http://127.0.0.1:${port}`) {
    throw new Error('Invalid runner port');
  }
  const token = (await readFile(tokenFile, { encoding: 'utf8', signal })).trim();
  if (!token || /\s/u.test(token)) {
    throw new Error('Invalid workflow credential');
  }
  return { endpoint, token, runId, cwd };
}
