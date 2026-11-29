import { defineWorkflow } from "@cooplet/workflow";

// Bound the fixture lifetime if its supervising test exits before answering.
setTimeout(() => process.exit(2), 45_000).unref();

defineWorkflow({
  async run(ctx) {
    return ctx.step("deployment-approval", (s) =>
      s.ask({ prompt: "Approve the fixture deployment?", mode: "text" }),
    );
  },
});
