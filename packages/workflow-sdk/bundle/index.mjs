import { open, readFile } from "node:fs/promises";
import { Buffer } from "node:buffer";
import { createHash } from "node:crypto";
import { constants } from "node:fs";
import { basename, resolve } from "node:path";
import { setTimeout } from "node:timers/promises";
// src/json.ts
const RESULT_BYTES = 3145728;
var WorkflowError = class extends Error {
	code;
	status;
	interruption;
	constructor(code, message, options = {}) {
		super(message);
		this.name = "WorkflowError";
		this.code = code;
		this.status = options.status;
		this.interruption = options.interruption ?? false;
	}
};
function isRecord(value) {
	return typeof value === "object" && value !== null && !Array.isArray(value);
}
function wireJson(value, maxBytes) {
	const json = JSON.stringify(jsonValue(value, /* @__PURE__ */ new WeakSet(), 0));
	if (maxBytes !== void 0 && Buffer.byteLength(json) > maxBytes) throw new WorkflowError("result_too_large", "The workflow value exceeds the JSON size limit");
	return json;
}
function jsonValue(value, ancestors, depth) {
	if (value === null || typeof value === "boolean") return value;
	if (typeof value === "string") return validateString(value);
	if (typeof value === "number" && Number.isFinite(value)) return value;
	if (typeof value !== "object" || depth > 120 || ancestors.has(value)) throw new WorkflowError("invalid_json", "Expected a finite, acyclic JSON value");
	ancestors.add(value);
	try {
		if (Array.isArray(value)) return Array.from(value, (item) => jsonValue(item, ancestors, depth + 1));
		if (Object.getPrototypeOf(value) !== null && Object.getPrototypeOf(value) !== Object.prototype) throw new WorkflowError("invalid_json", "Expected a plain JSON object");
		return Object.fromEntries(Object.entries(value).filter(([, item]) => item !== void 0).map(([key, item]) => [validateString(key), jsonValue(item, ancestors, depth + 1)]));
	} finally {
		ancestors.delete(value);
	}
}
function validateString(value) {
	if (/[\uD800-\uDFFF]/u.test(value)) throw new WorkflowError("invalid_json", "JSON strings must contain valid Unicode");
	return value;
}
// src/transport.ts
var ConnectionError = class extends Error {
	constructor(message) {
		super(message);
		this.name = "ConnectionError";
	}
};
function interrupted(error) {
	return error instanceof ConnectionError || error instanceof WorkflowError && error.interruption;
}
function apiProblem(body, status) {
	const code = isRecord(body) && typeof body.code === "string" ? body.code : "workflow_http_error";
	return new WorkflowError(code, isRecord(body) && typeof body.detail === "string" ? body.detail : "The Node rejected the request", {
		...status !== void 0 ? { status } : {},
		interruption: status === 401 || code === "delivery_unknown" || code === "operation_in_progress"
	});
}
function asInterruption(error) {
	if (error instanceof WorkflowError && !error.interruption) return new WorkflowError(error.code, error.message, {
		...error.status !== void 0 ? { status: error.status } : {},
		interruption: true
	});
	return error;
}
function segment(value) {
	if (value === "" || value === "." || value === "..") throw new WorkflowError("invalid_request", "Invalid resource identifier");
	return encodeURIComponent(value);
}
var WorkflowTransport = class {
	runPath;
	#env;
	#signal;
	constructor(env, signal) {
		this.#env = env;
		this.#signal = signal;
		this.runPath = `/v1/workflows/runs/${segment(env.runId)}`;
	}
	redact(message) {
		return message.replaceAll(this.#env.token, "[redacted]");
	}
	async fetch(path, init = {}, signal) {
		const requestSignal = signal ? AbortSignal.any([signal, this.#signal]) : this.#signal;
		requestSignal.throwIfAborted();
		const headers = new Headers(init.headers);
		headers.set("Authorization", `Bearer ${this.#env.token}`);
		try {
			return await fetch(`${this.#env.endpoint}${path}`, {
				...init,
				headers,
				redirect: "error",
				signal: requestSignal
			});
		} catch {
			requestSignal.throwIfAborted();
			throw new ConnectionError("Connection to the workflow Node was interrupted");
		}
	}
	async readJson(path) {
		return await this.readResponse(await this.fetch(path));
	}
	async post(path, value) {
		await this.postJson(path, wireJson(value));
	}
	async postJson(path, json) {
		const response = await this.fetch(path, jsonRequest(json));
		if (!response.ok) try {
			await this.readResponse(response);
		} catch (error) {
			if (response.status >= 500 || response.status === 429) throw asInterruption(error);
			throw error;
		}
		else await response.body?.cancel().catch(() => void 0);
	}
	async effect(path, init) {
		try {
			return await this.#effectOnce(path, init);
		} catch (error) {
			if (!(error instanceof ConnectionError)) throw error;
			return this.#effectOnce(path, init);
		}
	}
	async #effectOnce(path, init) {
		const response = await this.fetch(path, init);
		const key = response.status === 500 ? new Headers(init.headers).get("Idempotency-Key") : null;
		return {
			status: response.status,
			value: await this.readResponse(response, key)
		};
	}
	async readResponse(response, effectKey) {
		if (response.status === 204) return null;
		const contentType = response.headers.get("Content-Type")?.split(";", 1)[0];
		let body;
		try {
			body = await response.json();
		} catch {
			if (response.status === 401) throw apiProblem(null, response.status);
			throw new ConnectionError("The workflow Node did not return a complete JSON response");
		}
		if (!response.ok) {
			if (contentType !== "application/problem+json" || response.status >= 500) {
				const error = apiProblem(body, response.status);
				if (error.interruption || contentType === "application/problem+json" && error.code !== "internal_error") throw error;
				if (effectKey && contentType === "application/problem+json" && isRecord(body) && isRecord(body.extensions) && typeof body.extensions.operation_id === "string") throw await this.#confirmedInternalError(body.extensions.operation_id, effectKey);
				throw new ConnectionError("The workflow Node could not confirm the request");
			}
			throw apiProblem(body, response.status);
		}
		return body;
	}
	async #confirmedInternalError(id, key) {
		let receipt;
		try {
			const response = await this.fetch(`${this.runPath}/operations/${segment(id)}`, { headers: { "Idempotency-Key": key } });
			receipt = await this.readResponse(response);
		} catch (error) {
			throw asInterruption(error);
		}
		if (isRecord(receipt) && receipt.operation_id === id && receipt.state === "failed" && isRecord(receipt.problem) && receipt.problem.code === "internal_error") return apiProblem(receipt.problem, 500);
		throw new ConnectionError("The workflow Node could not confirm the request");
	}
};
function jsonRequest(json, key, method = "POST") {
	const headers = new Headers({ "Content-Type": "application/json" });
	if (key !== void 0) headers.set("Idempotency-Key", key);
	return {
		method,
		headers,
		body: json
	};
}
// src/events.ts
var OperationEvents = class {
	#transport;
	#signal;
	#pending = /* @__PURE__ */ new Map();
	#stream;
	#listening = false;
	#connected = false;
	#cursor;
	constructor(transport, signal) {
		this.#transport = transport;
		this.#signal = signal;
		signal.addEventListener("abort", () => this.#rejectAll(signal.reason), { once: true });
	}
	wait(operationId) {
		this.#signal.throwIfAborted();
		return new Promise((resolve, reject) => {
			const waiter = {
				resolve: (value) => resolve(value),
				reject
			};
			const pending = this.#pending.get(operationId);
			if (pending) {
				pending.waiters.push(waiter);
				return;
			}
			const operation = {
				waiters: [waiter],
				checking: false,
				dirty: false
			};
			this.#pending.set(operationId, operation);
			if (this.#connected) this.#refresh(operationId, operation);
			this.#listen();
		});
	}
	#listen() {
		if (this.#listening || this.#pending.size === 0 || this.#signal.aborted) return;
		this.#listening = true;
		this.#listenForEvents().catch((error) => this.#rejectAll(asInterruption(error))).finally(() => {
			this.#listening = false;
			this.#listen();
		});
	}
	async #listenForEvents() {
		let retryDelay = 100;
		while (this.#pending.size && !this.#signal.aborted) {
			const stream = new AbortController();
			this.#stream = stream;
			let resync = false;
			try {
				const query = this.#cursor === void 0 ? "" : `?after=${this.#cursor}`;
				const response = await this.#transport.fetch(`${this.#transport.runPath}/events/stream${query}`, { headers: { Accept: "application/x-ndjson" } }, stream.signal);
				if (response.status === 410) {
					await response.body?.cancel();
					this.#cursor = void 0;
					resync = query !== "";
				} else {
					if (!response.ok) await this.#transport.readResponse(response);
					if (!response.body) throw protocolError("The operation event stream has no body");
					this.#connected = true;
					this.#refreshAll();
					for await (const frame of decodeFrames(response.body)) {
						retryDelay = 100;
						if (this.#acceptFrame(frame)) {
							this.#cursor = void 0;
							resync = query !== "";
							break;
						}
					}
				}
			} catch (error) {
				if (this.#signal.aborted) return;
				if (!(error instanceof ConnectionError) && !stream.signal.aborted) throw error;
			} finally {
				this.#connected = false;
				this.#stream = void 0;
				stream.abort();
			}
			if (this.#pending.size && !resync) {
				await setTimeout(retryDelay, void 0, { signal: this.#signal });
				retryDelay = Math.min(retryDelay * 2, 2e3);
			}
		}
	}
	#acceptFrame(frame) {
		if (!isRecord(frame)) throw protocolError("Invalid event stream frame");
		if (frame.type === "ping") return false;
		if (frame.type === "resync_required") return true;
		if (frame.type !== "event" || !isRecord(frame.event)) throw protocolError("Invalid event stream frame");
		const { seq, kind, payload } = frame.event;
		if (typeof seq !== "number" || !Number.isSafeInteger(seq) || seq < 1) throw protocolError("Invalid event sequence number");
		this.#cursor = seq;
		if (kind === "workflow.operation_finished" && isRecord(payload)) {
			const { operation_id } = payload;
			if (typeof operation_id !== "string") throw protocolError("Invalid operation event");
			const operation = this.#pending.get(operation_id);
			if (operation) this.#refresh(operation_id, operation);
		}
		return false;
	}
	#refreshAll() {
		for (const [id, operation] of this.#pending) this.#refresh(id, operation);
	}
	#refresh(id, operation) {
		operation.dirty = true;
		if (operation.checking) return;
		operation.checking = true;
		this.#readReceipt(id, operation).catch((error) => {
			if (error instanceof ConnectionError) {
				if (this.#pending.get(id) === operation) this.#stream?.abort();
			} else {
				this.#finish(id, operation);
				for (const waiter of operation.waiters) waiter.reject(error);
			}
		}).finally(() => {
			operation.checking = false;
			if (operation.dirty && this.#connected && this.#pending.get(id) === operation) this.#refresh(id, operation);
		});
	}
	async #readReceipt(id, operation) {
		while (operation.dirty && this.#pending.get(id) === operation) {
			operation.dirty = false;
			const path = `${this.#transport.runPath}/operations/${segment(id)}`;
			const value = await this.#transport.readJson(path).catch((error) => {
				throw asInterruption(error);
			});
			if (!isRecord(value) || value.operation_id !== id) throw protocolError("The operation receipt does not match the pending request");
			if (value.state === "pending") continue;
			if (value.state === "succeeded" && Object.hasOwn(value, "result")) {
				this.#finish(id, operation);
				for (const waiter of operation.waiters) waiter.resolve(value.result);
				return;
			}
			if (value.state === "failed") throw apiProblem(value.problem);
			if (value.state === "unknown") throw new WorkflowError("delivery_unknown", isRecord(value.problem) && typeof value.problem.detail === "string" ? value.problem.detail : "The operation outcome is unknown", { interruption: true });
			throw protocolError("Invalid operation receipt");
		}
	}
	#finish(id, operation) {
		if (this.#pending.get(id) === operation) this.#pending.delete(id);
		if (this.#pending.size === 0) this.#stream?.abort();
	}
	#rejectAll(error) {
		for (const operation of this.#pending.values()) for (const waiter of operation.waiters) waiter.reject(error);
		this.#pending.clear();
		this.#stream?.abort();
	}
};
function protocolError(message) {
	return new WorkflowError("workflow_protocol", message, { interruption: true });
}
async function* decodeFrames(stream) {
	const reader = stream.getReader();
	const decoder = new TextDecoder("utf-8", { fatal: true });
	let remaining = "";
	try {
		while (true) {
			const { done, value } = await reader.read().catch(() => {
				throw new ConnectionError("The workflow event stream was interrupted");
			});
			if (done) return;
			const lines = (remaining + decoder.decode(value, { stream: true })).split("\n");
			remaining = lines.pop() ?? "";
			for (const line of lines) if (line.trim()) yield JSON.parse(line);
		}
	} catch (error) {
		if (error instanceof ConnectionError) throw error;
		throw protocolError("The Node returned invalid NDJSON in the operation event stream");
	} finally {
		await reader.cancel().catch(() => void 0);
		reader.releaseLock();
	}
}
// src/context.ts
const MAX_BLOB_BYTES = 52428800;
var WorkflowSession = class {
	transport;
	#env;
	#attempt;
	#events;
	#active = /* @__PURE__ */ new Set();
	#logs = /* @__PURE__ */ new Set();
	#logError;
	constructor(env, attempt) {
		this.#env = env;
		this.#attempt = attempt;
		this.transport = new WorkflowTransport(env, attempt.signal);
		this.#events = new OperationEvents(this.transport, attempt.signal);
	}
	async load() {
		const { runPath } = this.transport;
		const run = await this.transport.readJson(runPath).catch((error) => {
			throw asInterruption(error);
		});
		if (!isRecord(run) || run.run_id !== this.#env.runId || run.state !== "running" || !Object.hasOwn(run, "params")) throw new WorkflowError("workflow_interrupted", "The workflow attempt is not active", { interruption: true });
		return run.params;
	}
	context() {
		return Object.freeze({
			runId: this.#env.runId,
			cwd: this.#env.cwd,
			signal: this.#attempt.signal,
			step: (key, fn) => this.#step(key, fn),
			log: (message, data) => this.#log(message, data)
		});
	}
	async flushLogs() {
		await Promise.all(this.#logs);
		if (this.#logError) throw this.#logError.error;
	}
	describe(error) {
		const code = error instanceof WorkflowError ? error.code : "workflow_failed";
		const message = error instanceof Error ? error.message : typeof error === "string" ? error : code;
		return {
			code: errorExcerpt(this.transport.redact(code), 128),
			message: errorExcerpt(this.transport.redact(message), 1024)
		};
	}
	async #step(key, fn) {
		this.#attempt.signal.throwIfAborted();
		if (!validKey(key)) throw new WorkflowError("invalid_step_key", "Invalid workflow step key");
		if (this.#active.has(key)) throw new WorkflowError("step_in_progress", `Workflow step "${key}" is already running`);
		const path = `${this.transport.runPath}/steps`;
		const jsonKey = JSON.stringify(key);
		this.#active.add(key);
		let open = true;
		try {
			const page = await this.transport.readJson(`${path}?key=${encodeURIComponent(key)}`).catch((error) => {
				throw asInterruption(error);
			});
			if (!isRecord(page) || !Array.isArray(page.items) || page.items.length > 1 || page.next_after !== void 0) throw invalidCheckpoint();
			if (page.items.length) {
				const checkpoint = page.items[0];
				if (!isRecord(checkpoint) || checkpoint.step_key !== key || !Object.hasOwn(checkpoint, "result_json")) throw invalidCheckpoint();
				if (checkpoint.status === "completed") return checkpoint.result_json;
				if (checkpoint.status === "failed") throw savedFailure(checkpoint.result_json);
				throw invalidCheckpoint();
			}
			await this.transport.post(path, {
				phase: "started",
				step_key: key
			});
			let json;
			try {
				const value = await fn(this.#stepContext(key, () => open));
				open = false;
				this.#attempt.signal.throwIfAborted();
				json = wireJson(value, RESULT_BYTES);
			} catch (error) {
				open = false;
				if (this.#attempt.signal.aborted || interrupted(error)) throw error;
				const failure = wireJson(this.describe(error));
				await this.#checkpoint(path, jsonKey, "failed", failure);
				throw error;
			}
			await this.#checkpoint(path, jsonKey, "completed", json);
			return JSON.parse(json);
		} catch (error) {
			if (interrupted(error)) this.#attempt.abort(error);
			throw error;
		} finally {
			this.#active.delete(key);
		}
	}
	async #checkpoint(path, jsonKey, status, json) {
		await this.transport.postJson(path, `{"phase":"${status}","step_key":${jsonKey},"result_json":${json}}`);
	}
	#stepContext(stepKey, isOpen) {
		const { runId, cwd } = this.#env;
		const { runPath } = this.transport;
		const checkScope = () => {
			this.#attempt.signal.throwIfAborted();
			if (!isOpen()) throw new WorkflowError("step_closed", "The workflow step has already finished");
		};
		let ordinal = 0;
		const nextKey = () => {
			checkScope();
			if (ordinal > 4294967295) throw new WorkflowError("step_effect_limit", "The workflow step ran too many effects");
			return createHash("sha256").update(JSON.stringify([
				"cooplet.workflow.step.v1",
				runId,
				stepKey,
				ordinal++
			])).digest("hex");
		};
		const mutate = async (path, body, method = "POST") => {
			const key = nextKey();
			return this.#effect(path, jsonRequest(wireJson(body), key, method));
		};
		const agent = (id) => `${runPath}/agents/${segment(id)}`;
		const thread = (id) => `${runPath}/threads/${segment(id)}`;
		const context = {
			runId,
			stepKey,
			cwd,
			signal: this.#attempt.signal,
			agents: {
				runOnce: (opts) => mutate("/v1/agents/run-once", opts),
				spawn: (opts) => mutate(`${runPath}/agents`, opts),
				run: (id, prompt, opts) => mutate(`${agent(id)}/run`, {
					...opts,
					prompt
				}),
				send: (id, prompt, opts) => mutate(`${agent(id)}/send`, {
					...opts,
					prompt
				}),
				stop: async (id) => {
					await mutate(`${agent(id)}/stop`, {});
				}
			},
			threads: {
				create: (opts) => mutate(`${runPath}/threads`, opts),
				post: (id, body, opts) => mutate(`${thread(id)}/posts`, {
					...opts,
					body
				}),
				read: async (id, opts) => {
					checkScope();
					const params = new URLSearchParams();
					if (opts?.since !== void 0) params.set("since_seq", String(opts.since));
					if (opts?.limit !== void 0) params.set("limit", String(opts.limit));
					const query = params.size === 0 ? "" : `?${params.toString()}`;
					try {
						const { posts } = await this.transport.readJson(`${thread(id)}/posts${query}`);
						return posts;
					} catch (error) {
						if (interrupted(error)) this.#attempt.abort(error);
						throw error;
					}
				},
				pin: (id, pinKey, valueJson, opts) => mutate(`${thread(id)}/pins/${segment(pinKey)}`, {
					...opts,
					value_json: valueJson
				}, "PUT")
			},
			ask: (question) => mutate(`${runPath}/ask`, question),
			blobs: {
				putBytes: async (bytes, opts) => {
					const key = nextKey();
					checkBlobSize(bytes.byteLength);
					return this.#putBlob(Uint8Array.from(bytes), opts.name, opts.mime_type, key);
				},
				putFile: async (path, opts) => {
					const key = nextKey();
					const bytes = await readBlob(resolve(cwd, path), this.#attempt.signal);
					checkScope();
					return this.#putBlob(bytes, opts?.name ?? basename(path), opts?.mime_type ?? "application/octet-stream", key);
				}
			},
			log: (message, data) => {
				checkScope();
				this.#log(message, data);
			}
		};
		Object.freeze(context.agents);
		Object.freeze(context.threads);
		Object.freeze(context.blobs);
		return Object.freeze(context);
	}
	async #effect(path, request) {
		try {
			const { status, value } = await this.transport.effect(path, request);
			if (status === 202) {
				if (!isRecord(value) || typeof value.operation_id !== "string") throw new WorkflowError("workflow_protocol", "The pending operation has no receipt ID", { interruption: true });
				return await this.#events.wait(value.operation_id);
			}
			return value;
		} catch (error) {
			if (interrupted(error)) this.#attempt.abort(error);
			throw error;
		}
	}
	#putBlob(bytes, name, mime, key) {
		return this.#effect("/v1/blobs", {
			method: "POST",
			body: bytes,
			headers: {
				"Content-Type": mime,
				"Idempotency-Key": key,
				"X-Cooplet-Filename": encodeURIComponent(name),
				"X-Cooplet-SHA256": createHash("sha256").update(bytes).digest("hex")
			}
		});
	}
	#log(message, data) {
		this.#attempt.signal.throwIfAborted();
		const suffix = data === void 0 ? "" : ` ${wireJson(data, RESULT_BYTES)}`;
		const json = wireJson({
			level: "info",
			message: this.transport.redact(message + suffix)
		});
		const pending = this.transport.postJson(`${this.transport.runPath}/logs`, json).catch((error) => {
			this.#logError ??= { error };
			if (interrupted(error)) this.#attempt.abort(error);
		}).finally(() => {
			this.#logs.delete(pending);
		});
		this.#logs.add(pending);
	}
};
function errorExcerpt(value, limit) {
	return Array.from(value.replace(/[\uD800-\uDFFF]/gu, "�")).slice(0, limit).join("");
}
function validKey(key) {
	return typeof key === "string" && key.length > 0 && key.length <= 128 && !/[^A-Za-z0-9._:-]/u.test(key);
}
function invalidCheckpoint() {
	return new WorkflowError("workflow_protocol", "The Node returned an invalid workflow checkpoint", { interruption: true });
}
function savedFailure(value) {
	if (isRecord(value) && typeof value.code === "string" && typeof value.message === "string") return new WorkflowError(value.code, value.message);
	return new WorkflowError("step_failed", "This workflow step failed in a previous attempt");
}
function checkBlobSize(bytes) {
	if (bytes > MAX_BLOB_BYTES) throw new WorkflowError("blob_too_large", "The workflow attachment exceeds 50 MiB");
}
async function readBlob(path, signal) {
	signal.throwIfAborted();
	const file = await open(path, constants.O_RDONLY | constants.O_NONBLOCK);
	try {
		const stats = await file.stat();
		if (!stats.isFile()) throw new WorkflowError("invalid_attachment", "The workflow attachment must be a regular file");
		checkBlobSize(stats.size);
		const chunks = [];
		let length = 0;
		for (;;) {
			signal.throwIfAborted();
			const { buffer, bytesRead } = await file.read({ buffer: /* @__PURE__ */ new Uint8Array(65536) });
			if (!bytesRead) break;
			length += bytesRead;
			checkBlobSize(length);
			chunks.push(buffer.subarray(0, bytesRead));
		}
		const bytes = Buffer.concat(chunks, length);
		return new Uint8Array(bytes.buffer, bytes.byteOffset, bytes.byteLength);
	} finally {
		await file.close();
	}
}
async function runWorkflow(session, spec) {
	const context = session.context();
	const finishPath = `${session.transport.runPath}/finish`;
	try {
		const params = await session.load();
		const output = await spec.run(context, params);
		await session.flushLogs();
		context.signal.throwIfAborted();
		const json = wireJson(output, RESULT_BYTES);
		await session.transport.postJson(finishPath, `{"status":"completed","result":${json}}`);
		return { exitCode: 0 };
	} catch (error) {
		if (context.signal.aborted || interrupted(error)) return {
			exitCode: 75,
			diagnostic: session.describe(error).message
		};
		const failure = session.describe(error);
		let exitCode = 1;
		try {
			await session.transport.post(finishPath, {
				status: "failed",
				error: failure
			});
		} catch (finishError) {
			if (context.signal.aborted || interrupted(finishError)) exitCode = 75;
		}
		return {
			exitCode,
			diagnostic: failure.message
		};
	}
}
// src/index.ts
let defined = false;
/** Registers and starts the single workflow for this worker process. */
function defineWorkflow(spec) {
	if (defined) throw new Error("A worker may define only one workflow");
	defined = true;
	const attempt = new AbortController();
	const stop = () => {
		attempt.abort(new WorkflowError("workflow_interrupted", "The workflow attempt was stopped", { interruption: true }));
	};
	process.once("SIGTERM", stop);
	process.once("SIGINT", stop);
	readEnvironment(attempt.signal).then(async (env) => {
		return runWorkflow(new WorkflowSession(env, attempt), spec);
	}).then((result) => {
		process.exitCode = result.exitCode;
		if (result.diagnostic) process.stderr.write(`Workflow: ${result.diagnostic}\n`);
	}).catch(() => {
		process.exitCode = attempt.signal.aborted ? 75 : 1;
		process.stderr.write("Workflow: unable to read the runner configuration\n");
	}).finally(() => {
		process.removeListener("SIGTERM", stop);
		process.removeListener("SIGINT", stop);
		attempt.abort();
	});
}
async function readEnvironment(signal) {
	const { COOPLET_RUN_ID: runId, COOPLET_ENDPOINT: endpoint, COOPLET_RUN_TOKEN_FILE: tokenFile, COOPLET_CWD: cwd } = process.env;
	if (!runId || !endpoint || !tokenFile || !cwd || !/^http:\/\/127\.0\.0\.1:[1-9][0-9]{0,4}$/u.test(endpoint)) throw new Error("Invalid runner configuration");
	const port = Number(endpoint.slice(17));
	if (port > 65535 || endpoint !== `http://127.0.0.1:${port}`) throw new Error("Invalid runner port");
	const token = (await readFile(tokenFile, {
		encoding: "utf8",
		signal
	})).trim();
	if (!token || /\s/u.test(token)) throw new Error("Invalid workflow credential");
	return {
		endpoint,
		token,
		runId,
		cwd
	};
}
export { defineWorkflow };
