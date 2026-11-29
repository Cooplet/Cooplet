type JsonObject = {
  readonly [key: string]: JsonValue | undefined;
};
type JsonValue = null | boolean | number | string | readonly JsonValue[] | JsonObject;
type AttachmentRef = {
  readonly blob_id: string;
  readonly name: string;
  readonly mime_type: string;
  readonly size_bytes: number;
  readonly sha256: string;
};
type DeliveryState = "accepted" | "dispatched" | "delivered" | "queued" | "busy" | "awaiting_approval" | "expired" | "unavailable" | "unknown";
type DeliveryReceipt = {
  readonly operation_id: string;
  readonly message_id?: string;
  readonly delivery_state: DeliveryState;
  readonly in_reply_to?: string;
};
type ThreadPost = {
  readonly seq: number;
  readonly post_id: string;
  readonly author_actor_id: string;
  readonly author_kind: "human" | "agent" | "service";
  readonly author_handle: string;
  readonly in_reply_to_post_id?: string;
  readonly question?: QuestionPayload;
  readonly answer?: AnswerPayload;
  readonly body: string;
  readonly mentions: readonly string[];
  readonly attachments: readonly AttachmentRef[];
  readonly created_at_ms: number;
};
type AgentSpawnOptions = {
  readonly template_id?: string;
  readonly client_kind?: string;
  readonly name?: string;
  readonly workspace_dir?: string;
  readonly node_id?: string;
  readonly overrides?: {
    readonly model?: string;
    readonly effort?: string;
    readonly approval?: string;
    readonly sandbox?: string;
  };
  /** Defaults to true. Node cleans up ephemeral agents when the workflow ends. */
  readonly ephemeral?: boolean;
};
type AgentTurnOptions = {
  readonly attachments?: readonly AttachmentRef[];
  readonly output_schema?: JsonValue;
  readonly timeout_ms?: number;
  readonly delivery_mode?: "direct_now" | "queue_until_idle";
};
type AgentRunOnceOptions = AgentSpawnOptions & AgentTurnOptions & {
  readonly prompt: string;
};
type AgentTurnResult<T extends JsonValue = JsonValue> = {
  readonly status: "completed" | "failed" | "cancelled";
  readonly text: string;
  readonly structured?: T;
};
type SpawnedAgent = {
  readonly participant_id: string;
  readonly name: string;
  readonly client_kind: string;
  readonly node_id: string;
};
type QuestionOption = {
  readonly id: string;
  readonly label: string;
  readonly description?: string;
};
type QuestionPayload = {
  readonly prompt: string;
  readonly mode: "single" | "multi" | "text";
  readonly options?: readonly QuestionOption[];
  readonly allow_free_text?: boolean;
  readonly expires_at_ms?: number;
};
type AnswerPayload = {
  readonly selected_option_ids: readonly string[];
  readonly text?: string;
};
type StepContext = {
  readonly runId: string;
  readonly stepKey: string;
  readonly cwd: string;
  readonly signal: AbortSignal;
  readonly agents: {
    /** Spawns an ephemeral agent, waits for one turn, then stops the agent. */
    runOnce<T extends JsonValue = JsonValue>(opts: AgentRunOnceOptions): Promise<AgentTurnResult<T>>;
    spawn(opts: AgentSpawnOptions): Promise<SpawnedAgent>;
    run<T extends JsonValue = JsonValue>(participantId: string, prompt: string, opts?: AgentTurnOptions): Promise<AgentTurnResult<T>>;
    send(participantId: string, prompt: string, opts?: Pick<AgentTurnOptions, "attachments" | "delivery_mode">): Promise<DeliveryReceipt>;
    stop(participantId: string): Promise<void>;
  };
  readonly threads: {
    create(opts: {
      readonly title: string;
      readonly topic?: string;
      readonly members?: readonly string[];
      readonly owner?: {
        readonly source: "launch";
        readonly local_member_key?: string;
      };
    }): Promise<{
      readonly thread_id: string;
    }>;
    post(threadId: string, body: string, opts?: {
      readonly attachments?: readonly AttachmentRef[];
      readonly mentions?: readonly string[];
    }): Promise<{
      readonly seq: number;
      readonly post_id: string;
    }>;
    read(threadId: string, opts?: {
      readonly since?: number;
      readonly limit?: number;
    }): Promise<readonly ThreadPost[]>;
    pin(threadId: string, pinKey: string, valueJson: JsonValue, opts?: {
      readonly post_id?: string;
      readonly expected_version?: number;
    }): Promise<{
      readonly version: number;
    }>;
  };
  /** Asks the Node operator or, for a Hub launch, the verified mailbox of the initiator. */
  ask(question: QuestionPayload): Promise<AnswerPayload>;
  readonly blobs: {
    putFile(localPath: string, opts?: {
      readonly name?: string;
      readonly mime_type?: string;
    }): Promise<AttachmentRef>;
    putBytes(bytes: Uint8Array, opts: {
      readonly name: string;
      readonly mime_type: string;
    }): Promise<AttachmentRef>;
  };
  log(message: string, data?: JsonObject): void;
};
type WorkflowContext = {
  readonly runId: string;
  readonly cwd: string;
  readonly signal: AbortSignal;
  /** Runs a named step or returns its persisted result. Distinct step keys can run in parallel. */
  step<T extends JsonValue>(key: string, fn: (stepCtx: StepContext) => Promise<T>): Promise<T>;
  log(message: string, data?: JsonObject): void;
};
type WorkflowDefinition<TInput extends JsonValue, TOutput extends JsonValue> = {
  readonly name?: string;
  readonly run: (ctx: WorkflowContext, input: TInput) => Promise<TOutput>;
};
/** Registers and starts the single workflow for this worker process. */
export declare function defineWorkflow<TInput extends JsonValue, TOutput extends JsonValue>(spec: WorkflowDefinition<TInput, TOutput>): void;
export type { AgentRunOnceOptions, AgentSpawnOptions, AgentTurnOptions, AgentTurnResult, AnswerPayload, AttachmentRef, DeliveryReceipt, DeliveryState, JsonObject, JsonValue, QuestionOption, QuestionPayload, SpawnedAgent, StepContext, ThreadPost, WorkflowContext };