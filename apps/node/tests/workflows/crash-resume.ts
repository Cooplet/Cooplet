import { appendFileSync, existsSync, renameSync, writeFileSync } from "node:fs";
import { defineWorkflow } from "@cooplet/workflow";

async function gate(path: string) {
  while (!existsSync(path)) {
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
}

defineWorkflow({
  async run(ctx) {
    const [first, second] = await Promise.all([
      ctx.step("seed-a", async () => {
        appendFileSync("seed-a.count", "a");
        return { seed: 21 };
      }),
      ctx.step("seed-b", async () => {
        appendFileSync("seed-b.count", "b");
        return null;
      }),
    ]);
    writeFileSync("before-effect", process.env.COOPLET_RUN_TOKEN_FILE ?? "");
    await gate("allow-effect");
    const result = await ctx.step("agent:turn", async (s) => {
      const outcome = await s.agents.runOnce<{ answer: number; payload: string }>({
        client_kind: "codex",
        prompt: "Return the fixture response.",
        output_schema: {
          type: "object",
          properties: { answer: { type: "integer" }, payload: { type: "string" } },
          required: ["answer", "payload"],
          additionalProperties: false,
        },
      });
      writeFileSync("after-effect.tmp", JSON.stringify({
        tokenFile: process.env.COOPLET_RUN_TOKEN_FILE,
        outcome,
      }));
      renameSync("after-effect.tmp", "after-effect");
      await gate("allow-checkpoint");
      return outcome;
    });
    return { first, second, result };
  },
});
