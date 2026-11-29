import { defineWorkflow } from "@cooplet/workflow";

defineWorkflow({
  async run(ctx) {
    const text = "界".repeat(800_000);
    const result = await ctx.step("large-a", async () => text);
    await ctx.step("large-b", async () => ({ text }));
    let oversizedRejected = false;
    try {
      // Quotes count twice in compact JSON. This exceeds the wire result limit.
      await ctx.step("oversized", async () => '"'.repeat(1_600_000));
    } catch {
      oversizedRejected = true;
    }
    return { result, oversizedRejected };
  },
});
