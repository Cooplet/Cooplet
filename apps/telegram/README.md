# Cooplet Telegram adapter

The adapter runs as a separate process. It connects one private Telegram bot and
one Telegram user to an existing Cooplet Node or Hub. It reads the public
Cooplet event stream and sends the owner's actions through the public HTTP API.

## Set up the bot

1. Create a dedicated bot with BotFather and put its token in a file owned by
   the adapter's OS user with mode 0600. Use a regular file with a single link.
2. Set the bot's callback query mode to **default** so button updates include
   the originating message. Enable forum topic mode in private chats to use
   one topic per agent or thread. If you want the Telegram client to keep new
   messages in General, disallow users from creating new topics.
3. Record the numeric Telegram user ID of the owner. Open a private chat with
   the bot and send /start after launching the adapter.

The adapter uses the cloud Bot API. It registers seven commands in English.
Groups and messages from other users are ignored.

## Connect to a local Node

Build with make setup and make build app=telegram from the repository root.
Start a [Node](../node/README.md) and use its private operator credential.

    target/debug/cooplet-telegram \
      --state-dir ./telegram-node \
      --bot-token-file ./telegram.token \
      --owner-telegram-user-id "$TELEGRAM_USER_ID" \
      node --operator-credential ./node-state/creds/operator.json \
      --workspace-dir /work/project

The Node credential binds the adapter to the Node's loopback endpoint and
operator identity. The optional workspace directory supplies a default for
agent creation and workflow runs.

## Connect to a Hub

Use the Hub's trusted ID and HTTPS origin. Local testing also supports an
explicit loopback origin. Provision a [Hub human member and bearer](../hub/README.md)
using the principal and token endpoints. Choose kind human_member, set the
allowed_nodes on the principal and token, and issue the token with is_admin
false. Grant collaborate for messaging or manage to also control agents,
respond to supported approvals, and run workflows. Save only the issued token
in a dedicated regular mode-0600 file owned by the adapter user.

    target/debug/cooplet-telegram \
      --state-dir ./telegram-hub \
      --bot-token-file ./telegram.token \
      --owner-telegram-user-id "$TELEGRAM_USER_ID" \
      hub --endpoint "$HUB_ORIGIN" --hub-id "$HUB_ID" \
      --bearer-file ./telegram-hub.token \
      --workspace "$NODE_ID=/work/project"

Repeat --workspace to configure defaults on different Nodes. Paths identify
directories on the executing Node. An explicit path takes precedence. The
adapter can otherwise inherit the selected agent's workspace when it belongs
to the same Node.

## Use the chat

| Command | Behavior |
| --- | --- |
| /start | Connect or resume delivery. A new connection starts at the current event head and displays pending approvals. |
| /status [--verbose] | List visible targets and their states. Show IDs and uncertain question displays with --verbose. |
| /use <name> | Select an agent or Hub thread for new messages in General or in single-chat mode. |
| /bind <name> | Bind an existing private topic to a visible agent or Hub thread. |
| /new <client\|template> [name] [node] [dir] | Start an agent. The bare names codex, agy and pi select a client. Use client: or template: to choose explicitly. |
| /stop [agent\|run_id] [node] | Stop the selected or named agent, or cancel a run. Supply the Node for a Hub run when its route is ambiguous. |
| /workflow run <name> [node] [dir] | Register a workflow run and show its run ID. |

Quote names or paths containing spaces. Reply to any chunk of a Cooplet message
to use its original conversation, including after switching the selected target.
Make the reply in the original chat and topic.
A Hub thread must be visible and selected or bound for its posts to appear.
Posting to the thread still requires the appropriate membership.

Reply to a Text question on its original card. A Single question may also
allow a text reply. Multi questions accept button selections and a Submit
action. When the question permits a comment, reply with text before submitting.
A workflow question addressed to the operator appears in General, including
when a run was launched from the CLI. An approval's buttons appear only when
the adapter and bearer can respond remotely. Otherwise follow the displayed
attach hint.

Send one document at a time. Incoming cloud files are limited to 20 MiB.
Use cooplet blob put for larger files and send the returned attachment through
Cooplet. The bot can send attachments from one byte through 50 MiB. For empty
or larger attachments it shows an authenticated download command.

## Recover delivery

Keep the same private state directory across restarts. It contains
telegram.sqlite3 and its SQLite sidecars. Use a fresh directory if you change
the bot, owner, Cooplet source or Cooplet identity. You can rotate either
credential while retaining the same identity. A pre-release schema change also
requires a fresh state directory. Run one process per bot under
the same runtime directory.

If Telegram may have taken a send or topic creation, the adapter records an
uncertain outcome. Use /status to see the event or snapshot position. Inspect
the chat first. If you find a topic created during the failed request, use
/bind inside it. Then acknowledge the paused position with /status ack <seq>
or /status ack snapshot <id>.<part>. Acknowledging an event continues with the
next event. Acknowledging a snapshot part continues with the remaining parts.

For an uncertain command, /status lists the update ID and whether Cooplet
accepted the action. Check Cooplet before issuing a new command. Use
/status ack update <id> to clear that diagnostic. The bot keeps up to 32
uncertain updates for 30 days. Send /start after unblocking the bot to resume
commands and message delivery. While paused, /status and its acknowledgements
remain available.

If the stream retention window moves beyond the saved cursor, the adapter
reconciles the visible catalog at the new event head. Questions whose answer
cannot be established become stale. The bot then resumes from that head.

## Exercise against real daemons

With Node.js 22.6 or later on PATH, build all binaries with make build. The
local integration test uses a loopback Bot API and disposable Node and Hub
state. Pass a fresh scratch directory.

    python3 apps/telegram/tests/real_daemons.py \
      --bin-dir target/debug \
      --scratch .artifacts/telegram-integration

A focused recovery test uses loopback fixtures for both HTTP APIs. It can stop
the adapter at an uncertain effect and force cursor loss without modifying a
Node or Hub database.

    python3 -B apps/telegram/tests/recovery.py \
      --binary target/debug/cooplet-telegram \
      --scratch .artifacts/telegram-recovery
