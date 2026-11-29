#!/usr/bin/env python3
"""Drive snapshots, approval decisions and interrupted effects through both HTTP boundaries."""

import argparse
import contextlib
import http.server
import json
from pathlib import Path
import re
import socket
import sqlite3
import threading
import urllib.parse

from real_daemons import TOKEN, bot_api, bot_args, daemon, private_write, until

NODE = "node_" + "0" * 25 + "1"
OWNER = "part_" + "0" * 25 + "2"
FIRST = "part_" + "0" * 25 + "3"
SECOND = "part_" + "0" * 25 + "4"
THIRD = "part_" + "0" * 25 + "5"
OPERATION = "op_" + "0" * 25 + "1"
BOUNDARY = 9


class NodeFixture(http.server.ThreadingHTTPServer):
    def __init__(self):
        super().__init__(("127.0.0.1", 0), NodeHandler)
        self.replies = {}
        self.posts = []
        self.events = []
        self.condition = threading.Condition()
        self.fail_stream = None
        self.last_seq = BOUNDARY
        self.agents = {
            FIRST: participant(FIRST, "first", "opaque-first-" * 7),
            SECOND: participant(SECOND, "second", "opaque-second-" * 7),
        }

    @property
    def endpoint(self):
        return "http://%s:%s" % self.server_address

    def next_event(self, kind, aggregate, id, payload):
        with self.condition:
            self.last_seq += 1
            sequence = self.last_seq
            event = {
                "seq": sequence, "event_id": f"evt_{sequence:026}",
                "source_kind": "node", "source_id": NODE, "kind": kind, "aggregate_type": aggregate,
                "aggregate_id": id, "created_at_ms": 1, "actor_id": None, "payload": payload,
            }
            self.events.append(event)
            self.condition.notify_all()
            return sequence

    def dm(self, body, **fields):
        id = "msg_" + f"{self.last_seq + 1:026}"
        self.next_event("message.created", "message", id, {
            "message_id": id, "sender_id": FIRST, "recipient_id": OWNER,
            "body": body, "attachments": [], "delivery_state": "delivered", **fields,
        })
        return id


def participant(id, name, approval=None):
    row = {
        "participant_id": id, "name": name, "kind": "agent",
        "state": "awaiting_approval" if approval else "idle",
    }
    if approval:
        row.update(approval_id=approval, can_respond_remotely=True, summary=f"Review {name}")
    return row


class NodeHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def json(self, value, code=200, mime="application/json"):
        body = json.dumps(value).encode()
        self.send_response(code)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        fixture = self.server
        url = urllib.parse.urlsplit(self.path)
        if url.path == "/v1/info":
            self.json({"node_id": NODE, "display_name": "Recovery fixture", "protocol_version": 1})
            return
        assert self.headers.get("Authorization") == "Bearer fixture-operator"
        if url.path == "/v1/whoami":
            self.json({"actor_id": OWNER, "principal_kind": "operator", "node_id": NODE,
                       "participant_id": OWNER, "name": "Fixture owner", "scopes": []})
        elif url.path == "/v1/participants":
            with fixture.condition:
                self.json({"items": list(fixture.agents.values())})
        elif url.path == "/v1/events":
            self.json({"items": [], "oldest_available_seq": 1, "latest_seq": fixture.last_seq,
                       "next_seq": fixture.last_seq, "has_more": False})
        elif url.path == "/v1/events/stream":
            after = int(urllib.parse.parse_qs(url.query)["after"][0])
            with fixture.condition:
                fail = fixture.fail_stream
                fixture.fail_stream = None
            if fail == "http":
                self.json({"type": "https://cooplet.dev/problems/resync-required",
                           "title": "Resync required", "detail": "Fixture gap", "status": 410,
                           "code": "resync_required", "retryable": False, "extensions": {
                               "oldest_available_seq": fixture.last_seq, "latest_seq": fixture.last_seq,
                           }},
                          410, "application/problem+json")
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/x-ndjson")
            self.end_headers()
            if fail == "terminal":
                self.frame({"type": "resync_required", "oldest_available_seq": fixture.last_seq,
                            "latest_seq": fixture.last_seq, "reason": "retention"})
                return
            for _ in range(50):
                with fixture.condition:
                    fixture.condition.wait_for(lambda: fixture.last_seq > after, timeout=0.1)
                    batch = [event for event in fixture.events if event["seq"] > after]
                try:
                    for event in batch:
                        self.frame({"type": "event", "event": event})
                        after = event["seq"]
                    if not batch:
                        self.frame({"type": "ping"})
                except OSError:
                    return
        else:
            self.json({}, 404)

    def frame(self, payload):
        self.wfile.write(json.dumps(payload).encode() + b"\n")
        self.wfile.flush()

    def do_POST(self):
        fixture = self.server
        assert self.headers.get("Authorization") == "Bearer fixture-operator"
        payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        key = self.headers["Idempotency-Key"]
        assert key
        with fixture.condition:
            existing = fixture.replies.get(key)
            if existing:
                old_path, prior, receipt = existing
                assert (self.path, payload) == (old_path, prior)
                self.json(receipt)
                return
            if self.path == "/v1/agents":
                assert set(payload) == {"client_kind", "name", "workspace_dir"}
                assert payload["client_kind"] == "agy"
                fixture.agents[THIRD] = participant(THIRD, payload["name"])
                receipt = {"operation_id": OPERATION, "participant_id": THIRD,
                           "node_id": NODE, "name": payload["name"], "client_kind": "agy"}
            elif self.path == f"/v1/participants/{SECOND}/approval":
                assert payload["approval_id"] == fixture.agents[SECOND]["approval_id"]
                receipt = {"operation_id": OPERATION, "participant_id": SECOND, **payload}
                fixture.agents[SECOND] = participant(SECOND, "second")
            else:
                self.json({}, 404)
                return
            fixture.posts.append((self.path, payload))
            fixture.replies[key] = (self.path, payload, receipt)
        if self.path.endswith("/approval"):
            fixture.next_event("participant.state_changed", "participant", SECOND, {"state": "idle"})
        if self.path == "/v1/agents":
            # Only the next request with the identical key may prove the receipt.
            self.close_connection = True
            self.connection.shutdown(socket.SHUT_RDWR)
        else:
            self.json(receipt)


@contextlib.contextmanager
def node():
    with NodeFixture() as fixture:
        thread = threading.Thread(target=fixture.serve_forever, daemon=True)
        thread.start()
        try:
            yield fixture
        finally:
            fixture.shutdown()
            thread.join()


def text(remote, fragment, after=0):
    return remote.find("sendMessage", lambda data: fragment in data["text"], after=after)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--scratch", type=Path, required=True)
    args = parser.parse_args()
    root = args.scratch.resolve()
    root.mkdir(mode=0o700)
    token = root / "telegram.token"
    private_write(token, TOKEN)
    operator = root / "operator.json"
    with node() as fixture, bot_api(topics=False) as remote:
        private_write(operator, json.dumps({"node_id": NODE, "participant_id": OWNER,
                                             "token": "fixture-operator", "endpoint": fixture.endpoint}))
        command = bot_args(args.binary.resolve(), root / "adapter", remote, token, [
            "node", "--operator-credential", operator, "--workspace-dir", "/fixture",
        ])
        remote.faults["sendMessage"] = lambda call: ("drop",) if call["text"].startswith("first —") else None
        with daemon(command, root / "first.log") as child:
            remote.command("/start")
            text(remote, "Connected.")
            _, result = text(remote, "first — awaiting approval")
            assert result is None
            fixture.dm("Arrived after the saved head")
            # An abrupt exit preserves an ambiguous external effect.
            child.kill()
            child.wait()
        with daemon(command, root / "second.log"):
            mark = remote.marker()
            remote.command("/status")
            text(remote, "unknown for snapshot 1.1", after=mark)
            remote.command("/status ack snapshot 1.2")
            text(remote, "No matching uncertain delivery.", after=mark)
            remote.command("/status ack snapshot 1.1")
            old_request, approved = remote.find("sendMessage", lambda data:
                data["text"].startswith("second — awaiting approval") and "reply_markup" in data,
                after=mark)
            original_button = old_request["reply_markup"]["inline_keyboard"][0][0]["callback_data"]
            text(remote, "Arrived after the saved head", after=mark)
            assert len([data for method, data, _ in remote.calls if method == "sendMessage"
                        and data["text"].startswith("first — awaiting approval")]) == 1

            with fixture.condition:
                fixture.agents[SECOND] = participant(SECOND, "second", "replacement-" * 9)
            new_mark = remote.marker()
            fixture.next_event("participant.awaiting_approval", "participant", SECOND, {
                "state": "awaiting_approval", "approval_id": "replacement-" * 9,
                "can_respond_remotely": True,
            })
            new_request, new_message = text(remote, "second — awaiting approval", after=new_mark)
            remote.button(approved, original_button)
            remote.button(new_message, new_request["reply_markup"]["inline_keyboard"][0][0]["callback_data"])
            text(remote, "Approval response accepted.", after=new_mark)
            assert len([post for path, post in fixture.posts if path.endswith("/approval")]) == 1
            assert fixture.posts[-1][1]["approval_id"] == "replacement-" * 9
            print("Snapshot restart and exact part ACK, two approval generations and stale button fencing", flush=True)

            remote.faults["sendMessage"] = lambda call: ("drop",) if call["text"] == "Agent newcomer started." else None
            mark = remote.marker()
            update = remote.command("/new agy newcomer")
            _, result = text(remote, "Agent newcomer started.", after=mark)
            assert result is None
            remote.command("/use first")
            text(remote, "Target selected. first", after=mark)
        with daemon(command, root / "third.log"):
            mark = remote.marker()
            remote.command("/status")
            status, _ = text(remote, f"Update {update} —", after=mark)
            assert "Cooplet accepted; Telegram receipt unknown" in status["text"]
            assert "Selected — first" in status["text"]
            assert len([post for path, post in fixture.posts if path == "/v1/agents"]) == 1
            remote.command(f"/status ack update {update}")
            text(remote, "Acknowledged.", after=mark)
            print("Lost Node POST response recovered under one key, lost Telegram receipt retained across later selection and restart", flush=True)

            mark = remote.marker()
            fixture.dm("", attachments=[{
                "blob_id": "blob_" + "0" * 25 + "6", "name": "large.bin",
                "mime_type": "application/octet-stream", "size_bytes": 50 * 1024 * 1024 + 1,
                "sha256": "0" * 64,
            }])
            hint, _ = text(remote, "large.bin (52428801 bytes)", after=mark)
            assert "cooplet --state-dir <node-state> blob get" in hint["text"]
            assert not any(name == "sendDocument" for name, _, _ in remote.calls[mark:])

            question = fixture.dm("", question={"mode": "single", "prompt": "Which release?",
                                                 "options": [{"id": "a", "label": "Stable"},
                                                             {"id": "b", "label": "Next"}]})
            _, card = text(remote, "Which release?", after=mark)
            remote.faults["editMessageText"] = (400, f"Bad Request: message is not modified {TOKEN}")
            fixture.next_event("question.answered", "message", question, {
                "question_message_id": question, "answer_message_id": "msg_" + "0" * 25 + "7",
                "answered_by": OWNER, "answer": {"selected_option_ids": ["a"]},
            })
            fixture.dm("Next after NotModified")
            text(remote, "Next after NotModified", after=mark)
            assert not any(name == "editMessageText" and data["message_id"] == card["message_id"]
                           for name, data, _ in remote.calls[mark:])
            fixture.dm("", question={"mode": "text", "prompt": "Open before retention loss"})
            _, stale_card = text(remote, "Open before retention loss", after=mark)
            print("Oversized outgoing hint and a definite NotModified edit", flush=True)

        stage = root / "adapter" / "telegram.sqlite3"

        def cursor():
            with contextlib.closing(sqlite3.connect(f"file:{stage}?mode=ro", uri=True)) as db:
                return db.execute("SELECT last_seq, snapshot_id, pending_json FROM event_cursor").fetchone()

        for frame in ("http", "terminal"):
            _, from_cursor, _ = cursor()
            with fixture.condition:
                fixture.fail_stream = frame
                head = fixture.last_seq
            mark = remote.marker()
            with daemon(command, root / f"resync-{frame}.log"):
                remote.find("setMyCommands", after=mark)
                until(lambda: (latest := cursor())[1] > from_cursor and latest[0] == head and latest[2] is None,
                      f"{frame} resync snapshot")
                if frame == "http":
                    stale, _ = text(remote, "This question is stale", after=mark)
                    assert stale["reply_parameters"] == {"message_id": stale_card["message_id"],
                                                          "allow_sending_without_reply": False}
                fixture.dm(f"Reconnected after {frame} resync")
                text(remote, f"Reconnected after {frame} resync", after=mark)
            print(f"Resynced after {frame} cursor loss", flush=True)


if __name__ == "__main__":
    main()
