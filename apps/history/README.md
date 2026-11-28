# Cooplet History

`cooplet-history` keeps a local SQLite archive of the events available from each configured Node or Hub. It retains complete EventBus envelopes, including workflow events and blob metadata. A Hub source archives its own journal and the Node events projected into it. For the full local journal, including events from a period when a Node was disconnected, configure that Node as a separate source.

Build from the repository root with `make build app=history`. The examples use `./target/debug/cooplet-history`.

## Configure a source

Choose an ordinary filename for the database, the TOML config, every token file, and each export. The suffixes `-wal`, `-shm`, `-journal`, and `.lock` are reserved, regardless of case. Keep the database in a directory owned by the account running History with mode `0700`. History can create the database directory if its parent already exists.

Follow the [Hub setup](../hub/README.md#initialize-and-run) and record the `hub_id` from `cooplet-hub init`. Create a read-only service principal and issue its token with the Hub's administrator bearer. The principal and its token both need `scopes: ["read"]` and `allowed_nodes: null` to read the full Hub archive. Use a trusted HTTPS origin for a remote Hub.

The following Bash example uses `curl`, `jq`, and `uuidgen`. Set `HUB_ID` to the recorded ID and adjust the administrator token path and origin for your deployment.

```bash
set -euo pipefail
HUB_ORIGIN=http://127.0.0.1:8200
ADMIN_TOKEN_FILE=./hub-state/admin.token
mkdir -m 700 private

admin_post() {
  printf 'header = "Authorization: Bearer %s"\n' "$(<"$ADMIN_TOKEN_FILE")" |
    curl --config - --silent --show-error --fail \
      --header "X-Cooplet-Hub: $HUB_ID" --header "Idempotency-Key: $1" \
      --json "$3" "$HUB_ORIGIN$2"
}

PRINCIPAL_ID=$(admin_post "$(uuidgen)" /v1/principals \
  '{"kind":"service","username":"history","display_name":"History","scopes":["read"],"allowed_nodes":null}' |
  jq -er .principal_id)
EXPIRES_AT_MS=$(( ($(date +%s) + 30 * 24 * 60 * 60) * 1000 ))
(
  umask 077
  set -C
  admin_post "$(uuidgen)" "/v1/principals/$PRINCIPAL_ID/tokens" \
    "{\"label\":\"history\",\"scopes\":[\"read\"],\"allowed_nodes\":null,\"expires_at_ms\":$EXPIRES_AT_MS}" |
    jq -er .token > private/history.token
)
```

Save the token from the first successful issuance response. A retry with the same idempotency key returns a receipt without the secret. If the token was lost, revoke it and issue a replacement with a new key.

Save `history.toml` alongside `private/` in a trusted directory and replace the source ID with the full ID recorded at initialization. The config selects where History sends each bearer. Use a regular, single-link file owned by the account running History, with write permission restricted to its owner (for example, `0644` or `0600`).

```toml
db = "private/history.sqlite3"
max_page_count = 1048576

[[sources]]
id = "<issued-hub-id>"
endpoint = "http://127.0.0.1:8200"
token_file = "private/history.token"
```

Relative paths resolve from the TOML directory. Token files are regular, single-link files owned by the current user with mode `0600`. Put one bearer in each file with an optional trailing newline. To add a Node, use its local IP loopback origin, its `node_id`, and a pre-issued `adapter` credential scoped to `read`. The current Node CLI has no public command to issue that credential.

## Run and inspect

```sh
./target/debug/cooplet-history run --config history.toml
./target/debug/cooplet-history run --config history.toml --once
./target/debug/cooplet-history status --config history.toml
```

Continuous mode reconnects after temporary source failures, including a reverse proxy's rate-limit or unavailable response. Send `SIGINT` or `SIGTERM` to flush accepted events and close the database. `--once` exits successfully after every source's initial head is committed, even if new events arrive while it runs. Run a single writer per database. Offline commands can read while it runs, and `status` works without network access or token files.

The stored cursor is the last journal position processed. It may be ahead of the most recent archived envelope if the source's projection hides events. When retention has removed an unread range, History records the inclusive interval in `archive_gaps` and continues. Status reports each source's committed cursor, gap count, and event count. Source IDs remain in the archive after removal from the config.

`max_page_count` limits the database's page count, excluding the WAL and other sidecars. A write failure stops the process. On restart, History reads the last committed cursor from the database. The archive retains its rows until the operator retires the database. A long-running export may delay WAL checkpoints.

## Query and export

```sh
./target/debug/cooplet-history query --db private/history.sqlite3 \
  --kind workflow.log --since 2026-01-01T00:00:00Z --limit 50
./target/debug/cooplet-history export --db private/history.sqlite3 \
  --format jsonl --out history.jsonl
```

Both accept `--source ID`, `--aggregate ID`, and an inclusive RFC 3339 `--since`. Query also accepts `--kind KIND`, `--actor ID`, and `--contains SUBSTRING` for a literal, case-sensitive search of stored envelope JSON. Filters combine with AND. Query returns the latest matching envelopes first. Export streams all matching envelopes in source and sequence order, even if event timestamps aren’t monotonic. Each output line is one full EventEnvelope. Gaps are recorded separately in SQLite.

Export uses stdout by default. A file destination is created with mode `0600` and must be new. Check the exit status before consuming the output.
