#!/usr/bin/env python3
"""Exercise the Telegram adapter against real Cooplet binaries and a loopback Bot API."""

import argparse
import contextlib
from email import policy
from email.parser import BytesParser
import hashlib
import http.server
import itertools
import json
import os
from pathlib import Path
import re
import socket
import sqlite3
import subprocess
import threading
import time
import urllib.error
import urllib.request

OWNER = 987654321
BOT_ID = 8787878
TOKEN = f"{BOT_ID}:fixture_secret_never_print"
PROMPT = "Approve the Telegram test run?"
COMMANDS = {"start", "status", "bind", "use", "new", "stop", "workflow"}
COUNTER = itertools.count(1)


def until(check, label, seconds=25):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        value = check()
        if value:
            return value
        time.sleep(0.025)
    raise AssertionError(f"Timed out waiting for {label}")


def api(origin, path, bearer=None, data=None, hub=None, binary=None):
    headers = {}
    if bearer:
        headers["Authorization"] = f"Bearer {bearer}"
    if hub:
        headers["X-Cooplet-Hub"] = hub
    if data is not None or binary is not None:
        headers["Idempotency-Key"] = f"telegram-fixture-{next(COUNTER)}"
        headers["Content-Type"] = "application/json" if binary is None else "application/octet-stream"
    if binary is not None:
        headers["X-Cooplet-Filename"] = "fixture.bin"
    body = binary if binary is not None else None if data is None else json.dumps(data).encode()
    req = urllib.request.Request(origin + path, data=body, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=15) as response:
            return json.load(response)
    except urllib.error.HTTPError as err:
        payload = err.read().decode()
        raise AssertionError(f"{req.get_method()} {path} returned {err.code}: {payload}") from None


def private_write(path, text):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as file:
        file.write(text)


class BotApi(http.server.ThreadingHTTPServer):
    def __init__(self, topics):
        super().__init__(("127.0.0.1", 0), BotHandler)
        self.topics = topics
        self.pending = []
        self.calls = []
        self.next_update = 1
        self.next_message = 1000
        self.next_topic = 300
        self.condition = threading.Condition()
        self.faults = {}
        self.files = {}

    @property
    def origin(self):
        return "http://%s:%s" % self.server_address

    def command(self, text, parent=None, topic=0, user=OWNER, **fields):
        with self.condition:
            update = self.next_update
            self.next_update += 1
            message = {
                "message_id": update, "date": 1, "chat": {"id": user, "type": "private"},
                "from": {"id": user, "is_bot": False}, **fields,
            }
            if text is not None:
                message["text"] = text
            if topic:
                message["message_thread_id"] = topic
            if parent:
                message["reply_to_message"] = parent
            self.pending.append({"update_id": update, "message": message})
            self.condition.notify_all()
            return update

    def button(self, message, data, user=OWNER):
        with self.condition:
            update = self.next_update
            self.next_update += 1
            self.pending.append({"update_id": update, "callback_query": {
                "id": str(update), "from": {"id": user}, "message": message, "data": data,
            }})
            self.condition.notify_all()
            return update

    def find(self, method, predicate=lambda _data: True, after=0):
        def check():
            with self.condition:
                for name, data, result in self.calls[after:]:
                    if name == method and predicate(data):
                        return (data, result)
            return None
        return until(check, method)

    def marker(self):
        with self.condition:
            return len(self.calls)


class BotHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def reply(self, result=None, code=200, description=None):
        if description:
            payload = {"ok": False, "error_code": code, "description": description}
        else:
            payload = {"ok": True, "result": result}
        contents = json.dumps(payload).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(contents)))
        self.end_headers()
        with contextlib.suppress(BrokenPipeError, ConnectionResetError):
            self.wfile.write(contents)

    def do_GET(self):
        prefix = f"/file/bot{TOKEN}/documents/"
        if not self.path.startswith(prefix) or self.path[len(prefix):] not in self.server.files:
            self.reply(code=404, description="Unknown fixture attachment")
            return
        file, reported, length = self.server.files[self.path[len(prefix):]]
        self.send_response(200)
        self.send_header("Content-Type", "application/octet-stream")
        if length:
            self.send_header("Content-Length", str(len(file)))
        self.end_headers()
        with contextlib.suppress(BrokenPipeError, ConnectionResetError):
            self.wfile.write(file)

    def do_POST(self):
        prefix = f"/bot{TOKEN}/"
        if not self.path.startswith(prefix):
            self.reply(code=401, description=f"Reflected credential {TOKEN}")
            return
        method = self.path[len(prefix):]
        data = self.rfile.read(int(self.headers["Content-Length"]))
        if method == "sendDocument":
            envelope = f"Content-Type: {self.headers['Content-Type']}\r\n\r\n".encode()
            form = BytesParser(policy=policy.default).parsebytes(envelope + data)
            request = {}
            for part in form.iter_parts():
                name = part.get_param("name", header="content-disposition")
                payload = part.get_payload(decode=True)
                if name == "document":
                    request[name] = {"filename": part.get_filename(), "size": len(payload),
                                     "sha256": hashlib.sha256(payload).hexdigest()}
                elif name in {"chat_id", "message_thread_id"}:
                    request[name] = int(payload)
                else:
                    request[name] = payload.decode()
        else:
            request = json.loads(data)
        with self.server.condition:
            if method == "getUpdates":
                assert request["timeout"] == 25
                assert set(request["allowed_updates"]) == {"message", "callback_query"}
                offset = request.get("offset", 0)
                self.server.pending[:] = [update for update in self.server.pending if update["update_id"] >= offset]
                self.server.condition.wait_for(lambda: self.server.pending, timeout=0.3)
                updates = self.server.pending.copy()
            else:
                fault = self.server.faults.get(method)
                if callable(fault):
                    fault = fault(request)
                if fault:
                    del self.server.faults[method]
                    if fault[0] == "drop":
                        self.server.calls.append((method, request, None))
                        self.close_connection = True
                        with contextlib.suppress(OSError):
                            self.connection.shutdown(socket.SHUT_RDWR)
                        return
                    self.reply(code=fault[0], description=fault[1])
                    return
                if method == "getMe":
                    result = {"id": BOT_ID, "is_bot": True, "username": "fixturebot",
                              "has_topics_enabled": self.server.topics}
                elif method in {"setMyCommands", "answerCallbackQuery"}:
                    result = True
                elif method == "getFile":
                    file_id = request["file_id"]
                    _, size, _ = self.server.files[file_id]
                    result = {"file_path": f"documents/{file_id}"}
                    if size is not None:
                        result["file_size"] = size
                elif method == "sendDocument":
                    assert request["chat_id"] == OWNER
                    assert request.get("message_thread_id") != 0
                    self.server.next_message += 1
                    result = {"chat": {"id": OWNER, "type": "private"},
                              "message_id": self.server.next_message, "date": 1}
                    if "message_thread_id" in request:
                        result["message_thread_id"] = request["message_thread_id"]
                elif method == "createForumTopic":
                    self.server.next_topic += 1
                    result = {"message_thread_id": self.server.next_topic}
                elif method in {"sendMessage", "editMessageText"}:
                    assert request["chat_id"] == OWNER
                    assert "parse_mode" not in request
                    assert len(request["text"].encode("utf-16-le")) <= 8192
                    assert request.get("message_thread_id") != 0
                    assert "reply_to_message_id" not in request
                    markup = request.get("reply_markup", {})
                    assert not {"force_reply", "inline_keyboard"} <= set(markup)
                    for row in markup.get("inline_keyboard", []):
                        for button in row:
                            callback = button["callback_data"]
                            assert 1 <= len(callback.encode()) <= 64
                            assert not callback.startswith("q:") or len(callback) <= 18
                    self.server.next_message += 1
                    result = {"chat": {"id": OWNER, "type": "private"},
                              "message_id": request.get("message_id", self.server.next_message),
                              "text": request["text"], "date": 1}
                    if "message_thread_id" in request:
                        result["message_thread_id"] = request["message_thread_id"]
                    if method == "editMessageText":
                        for previous_method, _, previous in reversed(self.server.calls):
                            if (previous_method == "sendMessage" and previous
                                    and previous["message_id"] == result["message_id"]
                                    and "message_thread_id" in previous):
                                result["message_thread_id"] = previous["message_thread_id"]
                                break
                        result["text"] = f"  {result['text'].replace(chr(10), chr(13) + chr(10))} "
                else:
                    self.reply(code=404, description="Unexpected method")
                    return
                self.server.calls.append((method, request, result))
        self.reply(updates if method == "getUpdates" else result)



@contextlib.contextmanager
def bot_api(topics):
    with BotApi(topics) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield server
        finally:
            server.shutdown()
            thread.join()


@contextlib.contextmanager
def daemon(command, log, **kwargs):
    with log.open("wb") as output:
        child = subprocess.Popen(command, stdout=output, stderr=output, **kwargs)
        try:
            yield child
        finally:
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(15)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
    assert TOKEN not in log.read_text(errors="replace")


def node_client(path):
    def check():
        if not path.exists():
            return None
        creds = json.loads(path.read_text())
        try:
            api(creds["endpoint"], "/v1/health", creds["token"])
        except OSError:
            return None
        return lambda path, data=None, binary=None: api(
            creds["endpoint"], path, creds["token"], data, binary=binary)
    return until(check, "Node operator API")


def install_workflow(workspace):
    module = workspace / ".cooplet/workflows/telegram-ask/main.ts"
    module.parent.mkdir(parents=True)
    module.write_text(
        'import { defineWorkflow } from "@cooplet/workflow";\n'
        'defineWorkflow({ async run(ctx) {\n'
        f'  return ctx.step("ask", step => step.ask({{ prompt: "{PROMPT}", mode: "text" }}));\n'
        '} });\n'
    )


def bot_args(binary, directory, remote, credential, source):
    return [
        binary, "--state-dir", directory, "--bot-token-file", credential,
        "--owner-telegram-user-id", str(OWNER), "--telegram-api-origin", remote.origin, *source,
    ]


def run_from_telegram(remote, expected):
    mark = remote.marker()
    remote.command("/workflow run telegram-ask")
    receipt, _ = remote.find("sendMessage", lambda data: data["text"].startswith("Workflow "), after=mark)
    assert f"— {expected}." in receipt["text"], receipt["text"]
    return re.search(r"run_[a-z0-9]+", receipt["text"]).group()


def wait_for_prompt(remote, mark):
    request, card = remote.find("sendMessage", lambda data: PROMPT in data["text"], after=mark)
    assert request["reply_markup"] == {"force_reply": True}
    assert "message_thread_id" not in request
    return card


def run_cases(remote, node, launch_cli):
    mark = remote.marker()
    run = run_from_telegram(remote, "running")
    card = wait_for_prompt(remote, mark)
    remote.command("Accepted in Telegram", parent=card)
    completed = until(lambda: terminal(node, run, "completed"), "completed workflow")
    assert completed["result"]["text"] == "Accepted in Telegram"
    remote.find("sendMessage", lambda data: data.get("reply_parameters") == {
        "message_id": card["message_id"], "allow_sending_without_reply": False
    } and data["text"] == "✓ Answer: Accepted in Telegram", after=mark)
    print("Telegram run → ask → answer → completed", flush=True)

    mark = remote.marker()
    run = launch_cli()
    card = wait_for_prompt(remote, mark)
    remote.command("Accepted from CLI run", parent=card)
    result = until(lambda: terminal(node, run, "completed"), "CLI-started workflow")
    assert result["result"]["text"] == "Accepted from CLI run"
    print("CLI run → Telegram answer → completed", flush=True)

    mark = remote.marker()
    run = run_from_telegram(remote, "running")
    wait_for_prompt(remote, mark)
    remote.command(f"/stop {run}")
    until(lambda: terminal(node, run, "cancelled"), "cancelled workflow")
    print("Telegram cancel → cancelled workflow", flush=True)


def terminal(node, run, state):
    row = node(f"/v1/workflows/runs/{run}")
    return row if row["state"] == state else None


def hub_agents(remote, owner, node):
    mark = remote.marker()
    remote.command("/new agy hub-agent")
    remote.find("sendMessage", lambda data: data["text"] == "Agent hub-agent started.", after=mark)
    participant = until(lambda: next((p for p in owner("/v1/participants")["items"]
                                      if p["name"] == "hub-agent"), None), "new Hub agent in roster")
    remote.command("Sent to auto-selected Hub agent")
    received = until(lambda: next((row for row in node("/v1/messages")["items"]
                                   if row["body"] == "Sent to auto-selected Hub agent"), None),
                     "Hub message to automatically selected agent")
    assert received["recipient_id"] == participant["participant_id"]
    print("Hub /new consumes the bridge receipt and selects the created agent", flush=True)


def thread_cases(remote, owner, peer, peer_actor, topics):
    thread = owner("/v1/threads", {"title": "Telegram topic"})["thread_id"]
    owner(f"/v1/threads/{thread}/members/join", {"member_key": peer_actor})
    endpoint = f"/v1/threads/{thread}/posts"

    def post(body, **fields):
        return peer(endpoint, {"body": body, **fields})["post_id"]

    def telegram_post(body):
        return next((post for post in owner(endpoint)["posts"] if post["body"] == body), None)

    remote.command("/use #Telegram topic")
    remote.find("sendMessage", lambda data: "Target selected" in data["text"])
    mark = remote.marker()
    parent = post("First long post " + "📬" * 5000)
    if topics:
        _, topic = remote.find("createForumTopic", after=mark)
        topic_id = topic["message_thread_id"]
        matches = lambda data: data.get("message_thread_id") == topic_id
    else:
        topic_id = 0
        matches = lambda data: data["text"].startswith("[#Telegram topic] ")
    _, original = remote.find("sendMessage", lambda data: matches(data) and "First long post" in data["text"], after=mark)
    _, middle = remote.find("sendMessage", lambda data: matches(data) and "First long post" not in data["text"], after=mark)
    assert middle["message_id"] != original["message_id"]
    remote.command("Reply to middle chunk", parent=middle, topic=topic_id)
    reply = until(lambda: telegram_post("Reply to middle chunk"), "Cooplet reply to any chunk")
    assert reply["in_reply_to_post_id"] == parent
    assert "answer" not in reply
    external = {"origin": {"type": "user", "date": 1,
                           "sender_user": {"id": OWNER, "is_bot": False, "first_name": "Fixture"}}}
    for payload in ("Reply from elsewhere", "/new agy foreign-reply"):
        mark = remote.marker()
        remote.command(payload, topic=topic_id, external_reply=external)
        remote.find("sendMessage", lambda data: "different chat or topic" in data["text"], after=mark)
    assert not telegram_post("Reply from elsewhere")
    assert not any(p["name"] == "foreign-reply" for p in owner("/v1/participants")["items"])
    print("Thread delivery and reply to a middle chunk", flush=True)

    mark = remote.marker()
    single = post("", question={"mode": "single", "prompt": "Pick a release",
                                  "options": [{"id": "stable", "label": "Stable"},
                                              {"id": "beta", "label": "Beta"}]})
    request, card = remote.find("sendMessage", lambda data: "Pick a release" in data["text"], after=mark)
    stable = request["reply_markup"]["inline_keyboard"][0][0]["callback_data"]
    remote.button(card, stable, user=OWNER + 1)
    remote.button(card, stable)
    close, _ = remote.find("editMessageText", lambda data: data["message_id"] == card["message_id"], after=mark)
    assert close["text"] == "✓ Answer: Stable"
    assert close["reply_markup"] == {"inline_keyboard": []}
    replies = [post for post in owner(endpoint)["posts"] if post.get("in_reply_to_post_id") == single]
    assert len(replies) == 1 and replies[0]["answer"]["selected_option_ids"] == ["stable"]

    mark = remote.marker()
    multi = post("", question={"mode": "multi", "prompt": "Pick the recipients",
                                 "options": [{"id": "ops", "label": "Ops"},
                                             {"id": "qa", "label": "QA"}],
                                 "allow_free_text": True})
    request, card = remote.find("sendMessage", lambda data: "Pick the recipients" in data["text"], after=mark)
    ops = request["reply_markup"]["inline_keyboard"][0][0]["callback_data"]
    remote.button(card, ops)
    revised, _ = remote.find("editMessageText", lambda data: data["message_id"] == card["message_id"]
                             and data["reply_markup"]["inline_keyboard"][0][0]["text"] == "[x] Ops", after=mark)
    submit = revised["reply_markup"]["inline_keyboard"][-1][0]["callback_data"]
    remote.command("Please notify on-call", parent=card, topic=topic_id)
    remote.button(card, submit)
    done, _ = remote.find("editMessageText", lambda data: data["message_id"] == card["message_id"]
                          and data["reply_markup"] == {"inline_keyboard": []}, after=mark)
    assert done["text"] == "✓ Answer: Ops, Please notify on-call"
    replies = [post for post in owner(endpoint)["posts"] if post.get("in_reply_to_post_id") == multi]
    assert len(replies) == 1 and replies[0]["answer"]["text"] == "Please notify on-call"

    mark = remote.marker()
    original = post("", question={"mode": "text", "prompt": "State your reasons"})
    request, card = remote.find("sendMessage", lambda data: "State your reasons" in data["text"], after=mark)
    assert request["reply_markup"] == {"force_reply": True}
    owner(endpoint, {"body": "", "in_reply_to": original, "answer": {"text": "x" * 8000}})
    answer, _ = remote.find("sendMessage", lambda data: data.get("reply_parameters", {}).get("message_id") == card["message_id"], after=mark)
    assert answer["reply_parameters"]["allow_sending_without_reply"] is False
    assert answer["text"].startswith("✓ Answer: ") and answer["text"].endswith("…")
    assert len(answer["text"].encode("utf-16-le")) == 8192
    print("Single, Multi, Text and external answer truncation", flush=True)

    if topics:
        mark = remote.marker()
        remote.faults["sendMessage"] = (400, "Bad Request: TOPIC_DELETED")
        post("Heal a deleted topic")
        _, created = remote.find("createForumTopic", after=mark)
        request, _ = remote.find("sendMessage", lambda data: data["text"] == "Heal a deleted topic", after=mark)
        assert request["message_thread_id"] == created["message_thread_id"] != topic_id
        print("Deleted topic recovered on delivery", flush=True)

    mark = remote.marker()
    remote.faults["sendMessage"] = (429, "Too Many Requests")
    start = time.monotonic()
    post("Retry after a definite rate limit")
    remote.find("sendMessage", lambda data: "Retry after a definite rate limit" in data["text"], after=mark)
    assert time.monotonic() - start >= 5
    print("Telegram 429 without parameters retries after the default delay", flush=True)

    mark = remote.marker()
    remote.faults["sendMessage"] = ("drop",)
    post("Telegram accepted before connection loss")
    _, lost = remote.find("sendMessage", lambda data: "connection loss" in data["text"], after=mark)
    assert lost is None
    remote.command("/status")
    status, _ = remote.find("sendMessage", lambda data: "Telegram delivery outcome unknown" in data["text"], after=mark)
    seq = re.search(r"unknown for (\d+)", status["text"]).group(1)
    remote.command(f"/status ack {seq}")
    remote.find("sendMessage", lambda data: "Acknowledged" in data["text"], after=mark)
    post("Next post after acknowledgement")
    remote.find("sendMessage", lambda data: "Next post after acknowledgement" in data["text"], after=mark)
    assert len([data for method, data, _ in remote.calls[mark:] if method == "sendMessage"
                and data["text"] == "Telegram accepted before connection loss"]) == 1
    print("Ambiguous Telegram send pauses and resumes without a duplicate", flush=True)
    return endpoint


def media_cases(remote, owner, peer, endpoint, peer_actor):
    mib = 1024 * 1024
    incoming = b"d" * (20 * mib)
    remote.files["exact-cloud-limit"] = (incoming, None, False)
    remote.command(None, caption="File received via Telegram", document={
        "file_id": "exact-cloud-limit", "file_name": "cloud.bin", "mime_type": "application/octet-stream",
    })

    def received():
        posts = owner(endpoint)["posts"]
        return next((post for post in posts if post["body"] == "File received via Telegram"), None)

    receipt = until(received, "streamed attachment", seconds=60)["attachments"][0]
    assert receipt["size_bytes"] == len(incoming)
    assert receipt["sha256"] == hashlib.sha256(incoming).hexdigest()
    mark = remote.marker()
    remote.command(None, document={"file_id": "too-large", "file_size": 20 * mib + 1})
    remote.find("sendMessage", lambda data: "up to 20 MiB" in data["text"], after=mark)
    assert not any(name == "getFile" and request["file_id"] == "too-large"
                   for name, request, _ in remote.calls[mark:])

    remote.files["wrong-size"] = (b"x", 2, True)
    mark = remote.marker()
    remote.command(None, caption="Size mismatch", document={"file_id": "wrong-size"})
    remote.find("sendMessage", lambda data: "incomplete or invalid" in data["text"], after=mark)
    assert all(post["body"] != "Size mismatch" for post in owner(endpoint)["posts"])

    mark = remote.marker()
    for payload in (b"", b"f" * (50 * mib)):
        attachment = peer("/v1/blobs", binary=payload)
        peer(endpoint, {"body": "", "attachments": [attachment]})
        if not payload:
            remote.find("sendMessage", lambda data: "(0 bytes)" in data["text"]
                        and "/v1/blobs/" in data["text"], after=mark)
        else:
            document, _ = remote.find("sendDocument", after=mark)
            assert document["document"]["size"] == 50 * mib
            assert document["document"]["sha256"] == hashlib.sha256(payload).hexdigest()
    print("Streamed 20 MiB inbound, 50 MiB outbound, oversized inbound, wrong length and empty outbound", flush=True)

    fresh_thread = owner("/v1/threads", {"title": "Document first"})["thread_id"]
    owner(f"/v1/threads/{fresh_thread}/members/join", {"member_key": peer_actor})
    mark = remote.marker()
    remote.command("/use #Document first")
    remote.find("sendMessage", lambda data: data["text"] == "Target selected. #Document first", after=mark)
    payload = b"first file in a new topic"
    attachment = peer("/v1/blobs", binary=payload)
    peer(f"/v1/threads/{fresh_thread}/posts", {"body": "", "attachments": [attachment]})
    _, topic = remote.find("createForumTopic", lambda data: data["name"] == "#Document first", after=mark)
    document, _ = remote.find("sendDocument", after=mark)
    assert document["message_thread_id"] == topic["message_thread_id"]
    assert document["document"]["sha256"] == hashlib.sha256(payload).hexdigest()
    print("A verified attachment can be the first delivery in a private topic", flush=True)


def start_chat(remote):
    commands, _ = remote.find("setMyCommands")
    assert {command["command"] for command in commands["commands"]} == COMMANDS
    remote.command("/start", user=OWNER + 1)
    remote.command("/start")
    remote.find("sendMessage", lambda data: data["text"].startswith("Connected."))


def pinned_hub(binary, root, stack):
    subprocess.run([binary, "init", "--state-dir", root], check=True, stdout=subprocess.DEVNULL)
    log = root / "hub.log"
    stack.enter_context(daemon([
        binary, "run", "--state-dir", root, "--listen", "127.0.0.1:0",
        "--public-origin", "http://127.0.0.1:0",
    ], log))
    match = until(lambda: re.search(r"Hub listening on (127\.0\.0\.1:\d+)", log.read_text()), "Hub listener")
    origin = f"http://{match.group(1)}"
    hub_id = api(origin, "/v1/info")["hub_id"]
    admin_token = (root / "admin.token").read_text().strip()

    def admin(path, data=None):
        return api(origin, path, admin_token, data, hub_id)
    return origin, hub_id, admin


def human(admin, name, allowed):
    scopes = ["manage"]
    actor = admin("/v1/principals", {
        "kind": "human_member", "username": name, "display_name": name,
        "scopes": scopes, "allowed_nodes": allowed,
    })
    token = admin(f"/v1/principals/{actor['principal_id']}/tokens", {
        "label": name, "scopes": scopes, "allowed_nodes": allowed,
        "expires_at_ms": int(time.time() * 1000) + 3_600_000,
    })
    return actor, token["token"]


def node_messages(remote, node, markers, operator):
    owner = json.loads(operator.read_text())["participant_id"]

    def create(name):
        mark = remote.marker()
        remote.command(f"/new agy {name}")
        remote.find("sendMessage", lambda data: f"Agent {name} started." == data["text"], after=mark)
        row = next(p for p in node("/v1/participants")["items"] if p["name"] == name)
        return row["participant_id"]

    first = create("first")
    other = create("other")
    marker = markers / first
    creds = json.loads(Path(until(lambda: marker.read_text() if marker.exists() else None, "agent credential file")).read_text())
    mark = remote.marker()
    posted = api(creds["endpoint"], "/v1/messages", creds["token"], {"to": owner, "body": "First " + "📬" * 4500})
    _, middle = remote.find("sendMessage", lambda data: data["text"].startswith("[first] 📬"), after=mark)
    remote.command("/use other")
    remote.find("sendMessage", lambda data: data["text"].endswith("Target selected. other"), after=mark)
    remote.command("Response to first", parent=middle)
    remote.command("Response to active other")

    def messages():
        by_body = {item["body"]: item for item in node("/v1/messages")["items"]}
        return by_body if "Response to first" in by_body and "Response to active other" in by_body else None

    results = until(messages, "replies on original and active routes")
    assert results["Response to first"]["recipient_id"] == first
    assert results["Response to first"]["in_reply_to"] == posted["message_id"]
    assert "answer" not in results["Response to first"]
    assert results["Response to active other"]["recipient_id"] == other
    mark = remote.marker()
    remote.command("/stop first")
    remote.find("sendMessage", lambda data: data["text"].startswith("Agent — stopped"), after=mark)
    print("Standalone agents, /new, /use, Reply across selection and /stop", flush=True)
    return other


def connected_node_files(remote, node, node_cli, private, credentials, bridge_node, file):
    owner = json.loads(private.read_text())["participant_id"]
    agent = credentials["participant_id"]
    remote.files["one-byte"] = (b"x", 1, True)
    document = {"file_id": "one-byte", "file_size": 1, "file_name": "one.bin"}

    def parent(to, text):
        mark = remote.marker()
        receipt = api(credentials["endpoint"], "/v1/messages", credentials["token"], {"to": to, "body": text})
        _, telegram = remote.find("sendMessage", lambda data: text in data["text"], after=mark)
        return receipt["message_id"], telegram

    def received(body):
        return next((row for row in node("/v1/messages")["items"] if row["body"] == body), None)

    local, original = parent(owner, "Native local parent")
    remote.command(None, parent=original, caption="Native reply with file", document=document)
    attached = until(lambda: received("Native reply with file"), "native local file reply")
    assert attached["in_reply_to"] == local and attached["attachments"][0]["size_bytes"] == 1

    routed, original = parent(f"{bridge_node}/{owner}", "Hub-owned loopback parent")
    mark = remote.marker()
    remote.command(None, parent=original, caption="Fresh local file in Hub-owned reply", document=document)
    rejected, _ = remote.find("sendMessage", lambda data: "The document was not delivered" in data["text"], after=mark)
    assert "--target hub" in rejected["text"] and f"--in-reply-to {routed}" in rejected["text"]
    assert received("Fresh local file in Hub-owned reply") is None

    remote.command("/use other")
    remote.find("sendMessage", lambda data: "Target selected. other" in data["text"], after=mark)
    remote.command(None, caption="New document to the same local agent", document=document)
    independent = until(lambda: received("New document to the same local agent"), "new local document")
    assert independent["recipient_id"] == agent and "in_reply_to" not in independent

    file.write_bytes(b"x")
    attachment = subprocess.check_output([*node_cli, "blob", "put", file, "--target", "hub"], text=True)
    response = subprocess.check_output([*node_cli, "message", "send", "--to", agent, "--body", "",
                                        "--in-reply-to", routed, "--attach", attachment], text=True)
    assert json.loads(response)["delivery_state"] in {"accepted", "dispatched", "delivered"}
    print("Connected local Node routes Hub-owned replies and rejects fresh local attachments with two recovery paths", flush=True)


def main():
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("--bin-dir", type=Path, required=True)
    args.add_argument("--scratch", type=Path, required=True, help="New directory for integration state and logs")
    opts = args.parse_args()
    root = opts.scratch.resolve()
    root.mkdir(mode=0o700)
    binaries = opts.bin_dir.resolve()
    node_bin, hub_bin, telegram = (binaries / name for name in ("cooplet", "cooplet-hub", "cooplet-telegram"))
    node_state = root / "node"
    workspace = root / "workflow workspace"
    install_workflow(workspace)
    node_cli = [node_bin, "--state-dir", node_state]
    subprocess.run([*node_cli, "workflow", "init", "--workspace-dir", workspace], check=True, stdout=subprocess.DEVNULL)
    credential = root / "telegram.token"
    private_write(credential, TOKEN)
    operator = node_state / "creds/operator.json"

    markers = root / "participant-credentials"
    markers.mkdir()
    fixture_bin = Path(__file__).resolve().parent / "fixtures"
    environment = dict(os.environ, PATH=f"{fixture_bin}{os.pathsep}{os.environ['PATH']}",
                       TELEGRAM_FIXTURE_DIR=str(markers))
    with contextlib.ExitStack() as stack:
        stack.enter_context(daemon([*node_cli, "node", "run", "--workspace-dir", workspace], root / "node.log",
                                   env=environment))
        node = node_client(operator)
        with bot_api(topics=False) as remote:
            command = bot_args(telegram, root / "telegram-node", remote, credential, [
                "node", "--operator-credential", operator, "--workspace-dir", workspace,
            ])
            with daemon(command, root / "telegram-node.log"):
                start_chat(remote)
                alternative_state = command.copy()
                alternative_state[2] = root / "duplicate-state"
                duplicate = subprocess.run(alternative_state, capture_output=True, timeout=8)
                assert duplicate.returncode != 0 and TOKEN not in duplicate.stderr.decode()
                print("Standalone Node, single chat", flush=True)

                def launch_node():
                    result = subprocess.check_output([*node_cli, "workflow", "run", "telegram-ask",
                                                      "--workspace-dir", workspace])
                    return json.loads(result)["run_id"]

                run_cases(remote, node, launch_node)
                other_agent = node_messages(remote, node, markers, operator)

        origin, hub_id, admin = pinned_hub(hub_bin, root / "hub", stack)
        enrollment = admin("/v1/enrollment-tokens", {"name": "telegram-fixture"})
        node("/v1/bridge/enroll", {"hub_url": origin, "hub_id": hub_id, "token": enrollment["token"]})
        node_id = enrollment["node_id"]
        until(lambda: any(row["status"] == "online" for row in admin("/v1/nodes")["items"]), "enrolled Node")
        with bot_api(topics=False) as remote:
            # Telegram's update sequence continues across adapter restarts.
            remote.next_update = 1000
            command = bot_args(telegram, root / "telegram-connected-node", remote, credential, [
                "node", "--operator-credential", operator, "--workspace-dir", workspace,
            ])
            with daemon(command, root / "telegram-connected-node.log"):
                start_chat(remote)
                agent_creds = json.loads(Path((markers / other_agent).read_text()).read_text())
                connected_node_files(remote, node, node_cli, operator, agent_creds, node_id, root / "one.bin")
        _, bearer = human(admin, "telegram_owner", [node_id])
        peer_actor, peer_token = human(admin, "telegram_peer", [node_id])

        def owner(path, data=None):
            return api(origin, path, bearer, data, hub_id)

        def peer(path, data=None, binary=None):
            return api(origin, path, peer_token, data, hub_id, binary)

        bearer_file = root / "hub.token"
        private_write(bearer_file, bearer)
        with bot_api(topics=True) as remote:
            admin_command = bot_args(telegram, root / "telegram-admin", remote, credential, [
                "hub", "--endpoint", origin, "--hub-id", hub_id,
                "--bearer-file", root / "hub/admin.token",
            ])
            rejected = subprocess.run(admin_command, capture_output=True, timeout=8)
            assert rejected.returncode != 0 and b"non-admin human Hub bearer" in rejected.stderr
            assert not any(method == "setMyCommands" for method, _, _ in remote.calls)
            command = bot_args(telegram, root / "telegram-hub", remote, credential, [
                "hub", "--endpoint", origin, "--hub-id", hub_id, "--bearer-file", bearer_file,
                "--workspace", f"{node_id}={workspace}",
            ])
            with daemon(command, root / "telegram-hub.log"):
                start_chat(remote)
                print("Hub enrolled Node, scoped human bearer, private topics", flush=True)

                def launch_hub():
                    result = subprocess.check_output([
                        "curl", "--silent", "--show-error", "--fail-with-body",
                        "--header", f"Authorization: Bearer {bearer}",
                        "--header", f"X-Cooplet-Hub: {hub_id}",
                        "--header", "Content-Type: application/json",
                        "--header", f"Idempotency-Key: telegram-fixture-{next(COUNTER)}",
                        "--data", json.dumps({"target_node_id": node_id, "workflow_name": "telegram-ask",
                                              "workspace_dir": str(workspace), "params": {}}),
                        f"{origin}/v1/workflows/runs",
                    ])
                    return json.loads(result)["resource_id"]

                run_cases(remote, node, launch_hub)
                hub_agents(remote, owner, node)
                endpoint = thread_cases(remote, owner, peer, peer_actor["principal_id"], topics=True)
                media_cases(remote, owner, peer, endpoint, peer_actor["principal_id"])

    for state in ("telegram-node", "telegram-hub"):
        db = root / state / "telegram.sqlite3"
        assert db.stat().st_mode & 0o777 == 0o600
        with contextlib.closing(sqlite3.connect(f"file:{db}?mode=ro", uri=True)) as conn:
            tables = conn.execute("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%'")
            assert {name for (name,) in tables} == {"bot_state", "event_cursor", "bindings", "question_cards", "message_map"}
            assert not conn.execute("SELECT 1 FROM sqlite_schema WHERE type='trigger'").fetchone()


if __name__ == "__main__":
    main()
