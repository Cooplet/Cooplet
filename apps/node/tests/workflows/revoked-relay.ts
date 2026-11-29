import { renameSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { defineWorkflow } from "@cooplet/workflow";

// Observe the real pending response before the test releases the Hub upload.
const request = globalThis.fetch;
let replayAsk: (() => Promise<Response>) | undefined;
globalThis.fetch = async (...args) => {
  const response = await request(...args);
  const [url, options] = args;
  if (typeof url === "string" && url.endsWith("/ask") && options?.method === "POST") {
    replayAsk = () => request(...args);
  }
  if (
    typeof url === "string" &&
    url.endsWith("/posts") &&
    options?.method === "POST" &&
    response.status === 202
  ) {
    const cwd = process.env.COOPLET_CWD;
    if (!cwd) throw new Error("The runner did not set its working directory");
    const temporary = join(cwd, "relay-pending.tmp");
    writeFileSync(temporary, await response.clone().text());
    renameSync(temporary, join(cwd, "relay-pending.json"));
  }
  return response;
};

defineWorkflow({
  async run(ctx) {
    const { thread_id } = await ctx.step("board", (step) =>
      step.threads.create({ title: "Relay authorization fixture" }),
    );
    const attachment = await ctx.step("file", (step) =>
      step.blobs.putBytes(new TextEncoder().encode("relay attachment"), {
        name: "relay.txt",
        mime_type: "text/plain",
      }),
    );

    const rejection = await ctx.step("post", async (step) => {
      try {
        await step.threads.post(thread_id, "Requires live Hub authorization", {
          attachments: [attachment],
        });
      } catch (error) {
        if (error instanceof Error && "code" in error && error.code === "forbidden") {
          return error.code;
        }
        throw error;
      }
      throw new Error("The relay accepted a revoked Hub credential");
    });

    const local = await ctx.step("still-active", (step) =>
      step.blobs.putBytes(new Uint8Array([1, 2, 3]), {
        name: "local.txt",
        mime_type: "application/octet-stream",
      }),
    );
    const ask_replay = await ctx.step("revoked-ask", async (step) => {
      try {
        await step.ask({ prompt: "Can this workflow continue?", mode: "text" });
      } catch (error) {
        if (!(error instanceof Error && "code" in error && error.code === "forbidden") || !replayAsk) {
          throw error;
        }
        const replay = await replayAsk();
        if ((await replay.json()).code !== "forbidden") throw new Error("Unexpected ask receipt");
        return replay.status;
      }
      throw new Error("The revoked principal asked a question");
    });
    return { thread_id, rejection, local_size_bytes: local.size_bytes, ask_replay };
  },
});
