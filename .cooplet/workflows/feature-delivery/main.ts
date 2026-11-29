import { defineWorkflow, type JsonValue } from "@cooplet/workflow";

type FeatureInput = {
  readonly task: string;
  readonly max_fix_rounds?: number;
  readonly local_owner_member_key?: string;
};

type ReviewVerdict = {
  readonly approved: boolean;
  readonly summary: string;
  readonly blockers: readonly string[];
};

type FeatureOutput = {
  readonly status: "merged_ready" | "escalated";
  readonly thread_id: string;
  readonly rounds_used: number;
  readonly summary: string;
};

const REVIEW_SCHEMA = {
  type: "object",
  additionalProperties: false,
  required: ["approved", "summary", "blockers"],
  properties: {
    approved: { type: "boolean" },
    summary: { type: "string" },
    blockers: { type: "array", items: { type: "string" } },
  },
} as const satisfies JsonValue;

function excerpt(text: string, limit: number): string {
  return Array.from(text).slice(0, limit).join("");
}

defineWorkflow<FeatureInput, FeatureOutput>({
  name: "feature-delivery",
  async run(ctx, input) {
    if (typeof input.task !== "string" || !input.task.trim()) {
      throw new Error("A task is required");
    }
    const maxFixes = input.max_fix_rounds ?? 2;
    if (!Number.isSafeInteger(maxFixes) || maxFixes < 0 || maxFixes > 10) {
      throw new Error("max_fix_rounds must be an integer from 0 to 10");
    }
    const { thread_id } = await ctx.step("prepare:thread", (s) =>
      s.threads.create({
        title: `Feature: ${excerpt(input.task, 60)}`,
        owner: {
          source: "launch",
          ...(input.local_owner_member_key === undefined
            ? {}
            : { local_member_key: input.local_owner_member_key }),
        },
      }),
    );
    await ctx.step("prepare:announce", (s) =>
      s.threads.post(thread_id, excerpt(input.task.trim(), 1000)),
    );

    const implementation = await ctx.step("implement:initial", (s) =>
      s.agents.runOnce({ template_id: "rust-implementer", prompt: input.task }),
    );
    if (implementation.status !== "completed") {
      throw new Error(`Implementation ${implementation.status}`);
    }
    let latestReport = implementation.text;
    await ctx.step("implement:post", (s) =>
      s.threads.post(
        thread_id,
        excerpt(latestReport.trim(), 1000) || "Implementation completed.",
      ),
    );

    for (let fixes = 0; ; fixes++) {
      const review = await ctx.step(`review:${fixes}`, (s) =>
        s.agents.runOnce<ReviewVerdict>({
          template_id: "code-reviewer",
          output_schema: REVIEW_SCHEMA,
          prompt: `Review the current workspace against this task:\n${input.task}\nLatest report:\n${excerpt(latestReport, 2000)}`,
        }),
      );
      if (review.status !== "completed" || !review.structured) {
        throw new Error(`Review ended without a verdict (${review.status})`);
      }
      const verdict = review.structured;
      await ctx.step(`review:post-${fixes}`, (s) =>
        s.threads.post(
          thread_id,
          `Review ${fixes}: ${excerpt(verdict.summary, 1000)}`,
        ),
      );
      if (verdict.approved) {
        return {
          status: "merged_ready",
          thread_id,
          rounds_used: fixes,
          summary: verdict.summary,
        };
      }

      const findings = [verdict.summary, ...verdict.blockers]
        .map((text) => text.trim())
        .filter(Boolean)
        .join("\n");
      if (!findings)
        throw new Error("The review requested changes without an explanation");

      if (fixes === maxFixes) {
        const answer = await ctx.step("escalate:human", (s) =>
          s.ask({
            mode: "single",
            prompt: `The latest review requests changes: ${excerpt(findings, 400)}\nAccept the current revision?`,
            options: [
              { id: "accept", label: "Accept" },
              { id: "manual", label: "Continue manually" },
            ],
          }),
        );
        return {
          status: answer.selected_option_ids.includes("accept")
            ? "merged_ready"
            : "escalated",
          thread_id,
          rounds_used: fixes,
          summary: verdict.summary,
        };
      }

      const fix = await ctx.step(`fix:${fixes + 1}`, (s) =>
        s.agents.runOnce({
          template_id: "rust-implementer",
          prompt: `Address these review findings and run the tests:\n${findings}`,
        }),
      );
      if (fix.status !== "completed") throw new Error(`Fix ${fix.status}`);
      latestReport = fix.text;
      await ctx.step(`fix:post-${fixes + 1}`, (s) =>
        s.threads.post(
          thread_id,
          excerpt(latestReport.trim(), 1000) || "Fix completed.",
        ),
      );
    }
  },
});
