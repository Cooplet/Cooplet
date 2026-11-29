import { writeFileSync } from "node:fs";
import { join } from "node:path";
import { defineWorkflow } from "@cooplet/workflow";

defineWorkflow({
  async run(ctx, input) {
    const ownerOverride = input?.owner_override;
    if (typeof ownerOverride !== "string") throw new Error("The fixture requires an owner override");
    const { thread_id } = await ctx.step("board", (step) =>
      step.threads.create({
        title: "Workflow attachment board",
        owner: { source: "launch", local_member_key: ownerOverride },
      }),
    );

    writeFileSync(join(ctx.cwd, "notes with spaces.txt"), "file attachment");
    const [inline, file] = await Promise.all([
      ctx.step("inline", (step) =>
        step.blobs.putBytes(new TextEncoder().encode("inline attachment"), {
          name: "inline.txt",
          mime_type: "text/plain",
        }),
      ),
      ctx.step("file", (step) =>
        step.blobs.putFile("notes with spaces.txt", { mime_type: "text/plain" }),
      ),
    ]);
    const post = await ctx.step("post", (step) =>
      step.threads.post(thread_id, "Attached both files", { attachments: [inline, file] }),
    );
    const pin = await ctx.step("pin", (step) =>
      step.threads.pin(thread_id, "result", "verified", { post_id: post.post_id }),
    );
    const updatedPin = await ctx.step("pin-update", (step) =>
      step.threads.pin(thread_id, "result", "validated", {
        post_id: post.post_id,
        expected_version: pin.version,
      }),
    );
    await ctx.step("pin-conflict", async (step) => {
      try {
        await step.threads.pin(thread_id, "result", "stale", { expected_version: pin.version });
      } catch (error) {
        if (error instanceof Error && "code" in error && error.code === "pin_conflict") return true;
        throw error;
      }
      throw new Error("A stale expected pin version was accepted");
    });
    const posts = await ctx.step("read", (step) => step.threads.read(thread_id, { since: 0 }));
    return {
      thread_id,
      pin: updatedPin,
      uploaded: [inline, file],
      posts,
      large_output: "x".repeat(300 * 1024),
    };
  },
});
