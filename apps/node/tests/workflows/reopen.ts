import { defineWorkflow } from "@cooplet/workflow";
import { access, writeFile } from "node:fs/promises";
import { setTimeout } from "node:timers/promises";

const outputSchema = {
  type: "object",
  properties: { answer: { type: "integer" } },
  required: ["answer"],
  additionalProperties: false,
} as const;

defineWorkflow({
  run: async (ctx) => {
    const agent = await ctx.step("spawn", (step) => step.agents.spawn({ client_kind: "codex" }));
    const first = await ctx.step("first", (step) => step.agents.run(agent.participant_id, "first", {
      output_schema: outputSchema,
    }));
    await writeFile("first-turn", JSON.stringify({ agent, first }));
    for (;;) {
      try {
        await access("allow-second");
        break;
      } catch {
        await setTimeout(25);
      }
    }
    const [second, third] = await Promise.all([
      ctx.step("second", (step) => step.agents.run(agent.participant_id, "second", {
        delivery_mode: "queue_until_idle",
        output_schema: outputSchema,
      })),
      ctx.step("third", (step) => step.agents.run(agent.participant_id, "third", {
        delivery_mode: "queue_until_idle",
        output_schema: outputSchema,
      })),
    ]);
    return { participant_id: agent.participant_id, first, second, third };
  },
});
