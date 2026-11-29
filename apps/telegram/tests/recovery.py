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
ANSWER_ID = "msg_" + "0" * 25 + "7"
HUB = "hub_" + "0" * 25 + "1"


class NodeFixture(http.server.ThreadingHTTPServer):
    def __init__(self):
        super().__init__(("127.0.0.1", 0), NodeHandler)
        self.replies = {}
        self.posts = []
        self.events = []
        self.condition = threading.Condition()
        self.fail_stream = None
        self.last_seq = BOUNDARY
        self.answer_for = None
        self.answer_reads = 0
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
        elif url.path == f"/v1/messages/{ANSWER_ID}" and fixture.answer_for:
            fixture.answer_reads += 1
            self.json({"message_id": ANSWER_ID, "in_reply_to": fixture.answer_for,
                       "answer": {"selected_option_ids": ["a"]}})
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
        if self.path == "/v1/messages" and payload.get("answer") and fixture.answer_for:
            assert payload["in_reply_to"] == fixture.answer_for
            fixture.posts.append((self.path, payload))
            self.json({"type": "https://cooplet.dev/problems/question-already-answered",
                       "title": "Question already answered", "detail": "A winner exists.",
                       "status": 409, "code": "question_already_answered", "retryable": False,
                       "extensions": {"existing_answer_id": ANSWER_ID}},
                      409, "application/problem+json")
            return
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


def question_races(remote, fixture):
    options = [{"id": "a", "label": "Stable"}, {"id": "b", "label": "Next"}]
    mark = remote.marker()
    question = fixture.dm("", question={"mode": "multi", "prompt": "Toggle before terminal", "options": options})
    request, card = text(remote, "Toggle before terminal", after=mark)
    button = request["reply_markup"]["inline_keyboard"][0][0]["callback_data"]
    remote.faults["editMessageText"] = ("drop",)
    remote.button(card, button)
    _, edit = remote.find("editMessageText", lambda data: data["message_id"] == card["message_id"], after=mark)
    assert edit is None
    fixture.next_event("question.answered", "message", question, {
        "question_message_id": question, "answer_message_id": ANSWER_ID, "answered_by": OWNER,
        "answer": {"selected_option_ids": ["a"]},
    })

    def terminal(data):
        return data["message_id"] == card["message_id"] and data["reply_markup"] == {"inline_keyboard": []}

    remote.find("editMessageText", terminal, after=mark)
    mark = remote.marker()
    remote.button(card, button)
    text(remote, "This question has already been answered.", after=mark)
    remote.find("editMessageText", terminal, after=mark)
    print("Stale button reasserts terminal UI after an ambiguous Multi edit", flush=True)

    mark = remote.marker()
    fixture.answer_for = fixture.dm("", question={"mode": "single", "prompt": "Already answered elsewhere",
                                                   "options": options})
    request, card = text(remote, "Already answered elsewhere", after=mark)
    button = request["reply_markup"]["inline_keyboard"][0][0]["callback_data"]
    remote.faults["sendMessage"] = lambda call: ("drop",) if "Pause unrelated delivery" in call["text"] else None
    fixture.dm("Pause unrelated delivery")
    text(remote, "Pause unrelated delivery", after=mark)
    remote.command("/status")
    status, _ = text(remote, "Telegram delivery outcome unknown", after=mark)
    sequence = re.search(r"unknown for (\d+)", status["text"]).group(1)
    for _ in range(2):
        mark = remote.marker()
        remote.button(card, button)
        text(remote, "already been answered", after=mark)
    assert len([payload for path, payload in fixture.posts if path == "/v1/messages" and "answer" in payload]) == 1
    assert fixture.answer_reads == 1
    remote.command(f"/status ack {sequence}")
    answer, _ = remote.find("editMessageText", terminal, after=mark)
    assert answer["text"] == "✓ Answer: Stable"
    print("A confirmed 409 reads the winning answer and blocks further answer POSTs while egress is paused", flush=True)


def connect_node(root, fixture, remote, binary, token):
    operator = root / "operator.json"
    private_write(operator, json.dumps({"node_id": NODE, "participant_id": OWNER,
                                         "token": "fixture-operator", "endpoint": fixture.endpoint}))
    return bot_args(binary, root / "adapter", remote, token, [
        "node", "--operator-credential", operator, "--workspace-dir", "/fixture",
    ])


def read_cursor(root):
    path = root / "adapter/telegram.sqlite3"
    with contextlib.closing(sqlite3.connect(f"file:{path}?mode=ro", uri=True)) as db:
        return db.execute("SELECT last_seq, snapshot_id, pending_json FROM event_cursor").fetchone()


def resumed_controls(root, binary, token):
    root.mkdir(mode=0o700)
    with node() as fixture, bot_api(topics=False) as remote:
        fixture.agents = {FIRST: participant(FIRST, "worker"), SECOND: participant(SECOND, "worker")}
        command = connect_node(root, fixture, remote, binary, token)
        with daemon(command, root / "before.log"):
            remote.command("/start")
            text(remote, "Connected.")
            remote.command("/use worker")
            choices, _ = text(remote, "ambiguous")
            assert FIRST in choices["text"] and SECOND in choices["text"]
            # A choice list can outlive its grants while Telegram throttles it.
            # A newly unique match requires a fresh command from the owner.
            def shrink_choices(data):
                if "That name is ambiguous" in data["text"]:
                    del fixture.agents[SECOND]
                    return (429, "Too Many Requests")
                return None

            mark = remote.marker()
            remote.faults["sendMessage"] = shrink_choices
            remote.command("/stop worker")
            text(remote, "Repeat your command to choose a target.", after=mark)
            assert not any(method == "sendMessage" and SECOND in data["text"]
                           for method, data, _ in remote.calls[mark:])
            fixture.agents[SECOND] = participant(SECOND, "worker")
            remote.command(f"/use {FIRST}")
            text(remote, "Target selected.")
            remote.command("/status")
            status, _ = text(remote, "Selected — worker")
            assert status["text"].count("worker — idle") == 2

            remote.faults["sendMessage"] = (403, "Forbidden: bot was blocked by the user")
            remote.command("/status")
            remote.command("/new agy paused")
            remote.command("/status")
            text(remote, "Delivery paused.")
            assert not fixture.posts
            mark = remote.marker()
            remote.command("/start")
            text(remote, "Connected.", after=mark)
            remote.command("/new agy resumed")
            text(remote, "Agent resumed started.", after=mark)
            assert [data["name"] for path, data in fixture.posts if path == "/v1/agents"] == ["resumed"]

            fixture.dm("", question={"mode": "multi", "prompt": "Resume my selection",
                                     "options": [{"id": "a", "label": "A"}, {"id": "b", "label": "B"}]})
            request, card = text(remote, "Resume my selection")
            remote.faults["editMessageText"] = ("drop",)
            remote.button(card, request["reply_markup"]["inline_keyboard"][0][0]["callback_data"])
            remote.find("editMessageText", lambda data: data["message_id"] == card["message_id"])
            fixture.dm("Inbox still works")
            text(remote, "Inbox still works")
        mark = remote.marker()
        with daemon(command, root / "after.log"):
            edit, _ = remote.find("editMessageText", lambda data: data["message_id"] == card["message_id"],
                                  after=mark)
            assert any(button["text"] == "Submit" for row in edit["reply_markup"]["inline_keyboard"]
                       for button in row)
        print("Paused commands, unambiguous selection and recovery of an open Multi keyboard", flush=True)


def mode_change(root, binary, token):
    root.mkdir(mode=0o700)
    with node() as fixture, bot_api(topics=True) as remote:
        fixture.agents = {FIRST: participant(FIRST, "first")}
        command = connect_node(root, fixture, remote, binary, token)
        with daemon(command, root / "topics-first.log"):
            remote.command("/start")
            text(remote, "Connected.")
            fixture.dm("First private topic")
            first, _ = text(remote, "First private topic")
            assert first["message_thread_id"] > 0
            until(lambda: read_cursor(root)[0] == fixture.last_seq, "original topic checkpoint")
        remote.topics = False
        with daemon(command, root / "single.log"):
            fixture.dm("Single chat during mode change")
            single, _ = text(remote, "Single chat during mode change")
            assert single["text"].startswith("[first] ")
            assert "message_thread_id" not in single
            until(lambda: read_cursor(root)[0] == fixture.last_seq, "single-chat checkpoint")
        remote.topics = True
        mark = remote.marker()
        with daemon(command, root / "topics-again.log"):
            fixture.dm("Private topic after toggling back")
            _, new = remote.find("createForumTopic", after=mark)
            restored, _ = text(remote, "Private topic after toggling back", after=mark)
            assert restored["message_thread_id"] == new["message_thread_id"] != first["message_thread_id"]
        print("Mode changes preserve interest and start a fresh private topic", flush=True)


class HubHandler(NodeHandler):
    def end_headers(self):
        self.send_header("X-Cooplet-Hub", HUB)
        super().end_headers()

    def do_GET(self):
        path = urllib.parse.urlsplit(self.path).path
        if path == "/v1/info":
            self.json({"hub_id": HUB, "display_name": "Hub fixture", "protocol_version": 1})
            return
        assert self.headers["X-Cooplet-Hub"] == HUB
        if path.startswith("/v1/blobs/") and getattr(self.server, "blob_denial", None):
            status = self.server.blob_denial
            self.server.blob_reads += 1
            self.server.revoked = status == 401
            code = "unauthorized" if status == 401 else "not_found"
            self.json({"type": "about:blank", "title": "Attachment unavailable",
                       "code": code, "status": status, "detail": "Fixture read denied", "retryable": False},
                      status, "application/problem+json")
            return
        if self.server.revoked:
            self.server.revocation_checks += 1
            self.json({"type": "https://cooplet.dev/problems/unauthorized", "title": "Unauthorized",
                       "code": "unauthorized", "status": 401, "detail": "Revoked", "retryable": False},
                      401, "application/problem+json")
            return
        if path == "/v1/whoami":
            self.json({"actor_id": OWNER, "participant_id": OWNER, "principal_kind": "human_member",
                       "name": "Scoped human member", "scopes": ["collaborate"]})
        elif path == "/v1/nodes":
            self.json({"items": [{"node_id": NODE, "display_name": "Main", "status": "online"}]})
        elif path == "/v1/threads":
            self.json({"items": []})
        else:
            if path == "/v1/events/stream":
                self.server.stream.set()
            super().do_GET()


def revoked_while_waiting(root, binary, token):
    root.mkdir(mode=0o700)
    with node() as fixture, bot_api(topics=False) as remote:
        fixture.revoked = False
        fixture.revocation_checks = 0
        fixture.stream = threading.Event()
        fixture.agents = {FIRST: dict(participant(FIRST, "first"), node_id=NODE)}
        fixture.RequestHandlerClass = HubHandler
        bearer = root / "bearer"
        private_write(bearer, "fixture-operator")
        command = bot_args(binary, root / "adapter", remote, token, [
            "hub", "--endpoint", fixture.endpoint, "--hub-id", HUB, "--bearer-file", bearer,
        ])
        entered = threading.Event()
        release = threading.Event()

        def delay_status(data):
            if data["text"].startswith("Source: "):
                entered.set()
                assert release.wait(10)
                return (429, "Too Many Requests")
            return None

        with daemon(command, root / "app.log"):
            remote.command("/start")
            text(remote, "Connected.")
            assert fixture.stream.wait(10)
            remote.faults["sendMessage"] = delay_status
            remote.command("/status --verbose")
            assert entered.wait(10)
            try:
                with fixture.condition:
                    payload = "Private message queued while the Telegram effect is busy"
                    fixture.dm(payload, sender_node_id=NODE)
                    fixture.events[-1].update(source_kind="hub", source_id=HUB)
                until(lambda: read_cursor(root)[2], "egress waiting for the effects lock")
                fixture.revoked = True
            finally:
                release.set()
            until(lambda: fixture.revocation_checks > 0, "revalidation after waiting for the effect")
            status, _ = text(remote, "Cooplet is unavailable. Check the source and bearer.")
            assert FIRST not in status["text"]
            assert not any(name == "sendMessage" and FIRST in data["text"] for name, data, _ in remote.calls)
            assert not any(name == "sendMessage" and payload in data["text"] for name, data, _ in remote.calls)
        print("A queued Hub event revalidates the revoked bearer at publication time", flush=True)


def denied_attachment(root, binary, token, topics):
    root.mkdir(mode=0o700)
    with node() as fixture, bot_api(topics=topics) as remote:
        fixture.revoked = False
        fixture.revocation_checks = 0
        fixture.blob_denial = 401
        fixture.blob_reads = 0
        fixture.stream = threading.Event()
        fixture.agents = {FIRST: dict(participant(FIRST, "first"), node_id=NODE)}
        fixture.RequestHandlerClass = HubHandler
        bearer = root / "bearer"
        private_write(bearer, "fixture-operator")
        command = bot_args(binary, root / "adapter", remote, token, [
            "hub", "--endpoint", fixture.endpoint, "--hub-id", HUB, "--bearer-file", bearer,
        ])
        attachment = {
            "blob_id": "blob_" + "0" * 25 + "6", "name": "protected-filename.txt",
            "mime_type": "text/plain", "size_bytes": 1337, "sha256": "0" * 64,
        }
        with daemon(command, root / "app.log"):
            remote.command("/start")
            text(remote, "Connected.")
            assert fixture.stream.wait(10)
            with fixture.condition:
                if topics:
                    fixture.dm("", sender_node_id=NODE, question={
                        "mode": "text", "prompt": "Question expired before delivery", "expires_at_ms": 1,
                    })
                    fixture.events[-1].update(source_kind="hub", source_id=HUB)
                last_confirmed = fixture.last_seq
                fixture.dm("", sender_node_id=NODE, attachments=[attachment])
                fixture.events[-1].update(source_kind="hub", source_id=HUB)
            until(lambda: fixture.blob_reads == 1 and fixture.revoked, "401 from protected attachment GET")
            remote.command("/status")
            text(remote, "Cooplet is unavailable. Check the source and bearer.")
            assert read_cursor(root)[0] == last_confirmed
            assert not any(method == "createForumTopic" for method, _, _ in remote.calls)

            with fixture.condition:
                # Authentication recovers, but the resource remains hidden.
                fixture.blob_denial = 404
                fixture.revoked = False
                fixture.dm("Next event after hidden attachment", sender_node_id=NODE)
                fixture.events[-1].update(source_kind="hub", source_id=HUB)
            request, _ = text(remote, "Next event after hidden attachment")
            assert fixture.blob_reads == 2
            topics_created = [result["message_thread_id"] for method, _, result in remote.calls
                              if method == "createForumTopic"]
            assert topics_created == ([request["message_thread_id"]] if topics else [])
            assert not any(method == "sendDocument" or (
                method == "sendMessage" and any(value in data["text"]
                    for value in (attachment["blob_id"], attachment["name"], str(attachment["size_bytes"])))
            ) for method, data, _ in remote.calls)
        mode = "topics" if topics else "single chat"
        print(f"Attachment 401 pauses egress and a masked 404 advances without a Telegram effect ({mode})",
              flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--scratch", type=Path, required=True)
    args = parser.parse_args()
    root = args.scratch.resolve()
    root.mkdir(mode=0o700)
    token = root / "telegram.token"
    private_write(token, TOKEN)
    binary = args.binary.resolve()
    with node() as fixture, bot_api(topics=False) as remote:
        command = connect_node(root, fixture, remote, binary, token)
        remote.faults["sendMessage"] = lambda call: ("drop",) if call["text"].startswith("first —") else None
        with daemon(command, root / "first.log") as child:
            remote.command("/start")
            text(remote, "Connected.")
            _, result = text(remote, "first — awaiting approval")
            assert result is None
            fixture.next_event("participant.awaiting_approval", "participant", FIRST, {
                "state": "awaiting_approval", "approval_id": fixture.agents[FIRST]["approval_id"],
                "can_respond_remotely": True,
            })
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
            question_races(remote, fixture)
            fixture.dm("", question={"mode": "text", "prompt": "Open before retention loss"})
            _, stale_card = text(remote, "Open before retention loss", after=mark)
            until(lambda: read_cursor(root)[0] == fixture.last_seq, "stale question checkpoint")
            print("Oversized outgoing hint and a definite NotModified edit", flush=True)

        for frame in ("http", "terminal"):
            _, from_cursor, _ = read_cursor(root)
            with fixture.condition:
                fixture.fail_stream = frame
                head = fixture.last_seq
            mark = remote.marker()
            with daemon(command, root / f"resync-{frame}.log"):
                remote.find("setMyCommands", after=mark)
                until(lambda: (latest := read_cursor(root))[1] > from_cursor and latest[0] == head and latest[2] is None,
                      f"{frame} resync snapshot")
                if frame == "http":
                    stale, _ = text(remote, "This question is stale", after=mark)
                    assert stale["reply_parameters"] == {"message_id": stale_card["message_id"],
                                                          "allow_sending_without_reply": False}
                fixture.dm(f"Reconnected after {frame} resync")
                text(remote, f"Reconnected after {frame} resync", after=mark)
            print(f"Resynced after {frame} cursor loss", flush=True)

    resumed_controls(root / "controls", binary, token)
    mode_change(root / "mode", binary, token)
    revoked_while_waiting(root / "revoked", binary, token)
    denied_attachment(root / "denied-attachment", binary, token, topics=False)
    denied_attachment(root / "denied-attachment-topics", binary, token, topics=True)


if __name__ == "__main__":
    main()
