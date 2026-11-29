import type { WorkflowSession } from './context.js';
import { RESULT_BYTES, wireJson } from './json.js';
import { interrupted } from './transport.js';
import type { JsonValue, WorkflowContext } from './types.js';

export type WorkflowDefinition<TInput extends JsonValue, TOutput extends JsonValue> = {
  readonly name?: string;
  readonly run: (ctx: WorkflowContext, input: TInput) => Promise<TOutput>;
};

export const INTERRUPTED_EXIT: number = 75;

export async function runWorkflow<TInput extends JsonValue, TOutput extends JsonValue>(
  session: WorkflowSession,
  spec: WorkflowDefinition<TInput, TOutput>,
): Promise<{ exitCode: number; diagnostic?: string }> {
  const context = session.context();
  const finishPath = `${session.transport.runPath}/finish`;
  try {
    const params = await session.load<TInput>();
    const output = await spec.run(context, params);
    await session.flushLogs();
    context.signal.throwIfAborted();
    const json = wireJson(output, RESULT_BYTES);
    await session.transport.postJson(finishPath, `{"status":"completed","result":${json}}`);
    return { exitCode: 0 };
  } catch (error) {
    if (context.signal.aborted || interrupted(error)) {
      return { exitCode: INTERRUPTED_EXIT, diagnostic: session.describe(error).message };
    }
    const failure = session.describe(error);
    let exitCode = 1;
    try {
      await session.transport.post(finishPath, { status: 'failed', error: failure });
    } catch (finishError) {
      if (context.signal.aborted || interrupted(finishError)) {
        exitCode = INTERRUPTED_EXIT;
      }
    }
    return { exitCode, diagnostic: failure.message };
  }
}
