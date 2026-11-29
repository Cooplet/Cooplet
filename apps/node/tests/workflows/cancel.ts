import { spawn } from "node:child_process";
import { writeFileSync } from "node:fs";
import { defineWorkflow } from "@cooplet/workflow";

defineWorkflow({
  async run(ctx) {
    const child = spawn("/bin/sleep", ["60"]);
    writeFileSync("active-worker", JSON.stringify({
      child: child.pid,
      tokenFile: process.env.COOPLET_RUN_TOKEN_FILE,
    }));
    return ctx.step("long-turn", (s) => s.agents.runOnce({
      client_kind: "codex",
      prompt: "Stay busy until the workflow stops.",
    }));
  },
});
