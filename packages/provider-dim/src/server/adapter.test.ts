import {
  CheckpointId,
  EnvironmentId,
  MessageId,
  NodeId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { ChatAttachmentId, type ChatAttachment } from "@t3tools/contracts/chatAttachment";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2ProviderThread,
  OrchestrationV2ProviderTurn,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import { assert, describe, it } from "@effect/vitest";
import * as Cause from "effect/Cause";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";

import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import type * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import * as TestProviderHost from "@t3tools/provider-testing/TestProviderHost";

import { DIM_PROVIDER, makeDimAdapter } from "./adapter.ts";
import { DimDaemonError } from "./daemon.ts";
import { dimInstructionsWrittenByT3, dimSessionInstructions } from "./instructions.ts";
import { dimMcpBindingId } from "./mcpBinding.ts";
import { type DimNotice, isRecord, recordString } from "./protocol.ts";
import type { DimConnection } from "./transport.ts";
import { DimRpcError, DimTransportError } from "./transport.ts";

const INSTANCE_ID = ProviderInstanceId.make("dim");
const THREAD_ID = ThreadId.make("thread-adapter");
const PROVIDER_SESSION_ID = ProviderSessionId.make("provider-session-adapter");
const WORKSPACE = "/tmp/dim-adapter-workspace";
const SESSION_ID = "dim-session-1";

const isDimRpcError = Schema.is(DimRpcError);
const isDimTransportError = Schema.is(DimTransportError);

type Event = ProviderAdapter.ProviderAdapterEvent;
type RuntimeMode = "full-access" | "auto-accept-edits" | "approval-required";

const layers = Layer.mergeAll(
  TestProviderHost.layer(),
  IdAllocator.layer,
  McpProviderSessions.layer,
).pipe(Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)));

const modelSelection = (model = "default", effort?: string): ModelSelection => ({
  instanceId: INSTANCE_ID,
  model,
  ...(effort === undefined ? {} : { options: [{ id: "effort", value: effort }] }),
});

function attachedThread(nativeId: string): OrchestrationV2ProviderThread {
  return {
    id: ProviderThreadId.make("provider-thread-attached"),
    driver: DIM_PROVIDER,
    providerInstanceId: INSTANCE_ID,
    providerSessionId: PROVIDER_SESSION_ID,
    appThreadId: THREAD_ID,
    ownerNodeId: null,
    nativeThreadRef: { driver: DIM_PROVIDER, nativeId, strength: "strong" },
    nativeConversationHeadRef: null,
    status: "idle",
    firstRunOrdinal: null,
    lastRunOrdinal: null,
    handoffIds: [],
    forkedFrom: null,
    pendingBackgroundTasks: [],
    createdAt: DateTime.nowUnsafe(),
    updatedAt: DateTime.nowUnsafe(),
  };
}

const runtimePolicy = (runtimeMode: RuntimeMode) => ({
  runtimeMode,
  interactionMode: "default" as const,
  cwd: WORKSPACE,
});

class FakeDim {
  readonly requests: Array<{ method: string; params: Record<string, unknown> }> = [];
  preset: "read-only" | "workspace-write" | "full-access" = "full-access";
  allowedTools: string[] = [];
  disallowedTools: string[] = [];
  failSubmit = false;
  failStop = false;
  failMcpAttach = false;
  /** The MCP mount never answers; the daemon is still allowed to finish it later. */
  mcpAttachNever = false;
  /** Delays a successful attach, so the mount and adoption must share one budget. */
  mcpAttachDelay: Duration.Input | null = null;
  adoptMcpOnAttach = false;
  mcpAttachConflicts = 0;
  mcpRenewMissing = 0;
  attachGate: Deferred.Deferred<void> | null = null;
  failModelUpdate = false;
  failPermissionUpdate = false;
  failFork = false;
  failUsage = false;
  usageGate: Deferred.Deferred<void> | null = null;
  failRename = false;
  failQuestionRespond = false;
  /**
   * One entry per `approval.respond`: a Dim error to fail with, null to accept it, or a failure
   * that arrives after Dim has already noticed it resolved the approval.
   */
  approvalResponses: Array<
    | DimRpcError
    | DimTransportError
    | null
    | { readonly resolved: "allow" | "deny"; readonly failure: DimRpcError }
  > = [];
  pendingQuestionBatches: ReadonlyArray<unknown> = [];
  failPreview = false;
  failSkills = false;
  attachTitle: string | null = null;
  attachedRunning = false;
  features: string[] = ["session.create", "session.submit", "session.fork"];
  hostConfigVersion = 0;
  hostConfigAppend = "";
  hostConfigChangedElsewhere = false;
  hostConfigGetNever = false;
  skills: ReadonlyArray<{ readonly name: string; readonly userInvocable: boolean }> = [
    { name: "dimfixture", userInvocable: true },
    { name: "operatoronly", userInvocable: false },
  ];
  defaultModel = { providerId: "fixture", modelId: "default-model" };
  historyEvents: Array<{
    readonly id: string;
    readonly sequence: number;
    readonly create_at: number;
    readonly type: string;
    readonly name: string;
    readonly data: unknown;
  }> = [];
  forkSessionId = "dim-forked";
  compactMode: "completed" | "skipped" | "failed" = "completed";
  methods: string[] = [
    "session.context.compact",
    "session.context.usage",
    "session.question.pending",
    "session.question.respond",
    "session.rename",
    "session.exec.stop",
  ];
  private nextEvent = 1;
  private nextInput = 1;

  private readonly noticeQueue: Queue.Queue<DimNotice, Cause.Done>;
  private readonly closedDeferred: Deferred.Deferred<void>;

  constructor(
    noticeQueue: Queue.Queue<DimNotice, Cause.Done>,
    closedDeferred: Deferred.Deferred<void>,
  ) {
    this.noticeQueue = noticeQueue;
    this.closedDeferred = closedDeferred;
  }

  get hello() {
    return {
      instanceId: "dim-instance",
      serverVersion: "0.1.0-alpha.26",
      protocolVersion: 4,
      daemonProfile: { kind: "mock" as const },
      features: this.features,
    };
  }

  resolvedApprovals = new Map<string, "allow" | "deny">();

  get connection(): DimConnection {
    return {
      hello: this.hello,
      request: (method, params = {}, options) =>
        options?.timeout === undefined
          ? this.request(method, params)
          : this.request(method, params).pipe(
              Effect.timeoutOrElse({
                duration: options.timeout,
                orElse: () =>
                  Effect.fail(new DimTransportError({ detail: `Dim ${method} timed out` })),
              }),
            ),
      notices: Stream.fromQueue(this.noticeQueue),
      approvalResolved: (requestId) => this.resolvedApprovals.get(requestId),
      closed: Deferred.await(this.closedDeferred),
    };
  }

  push(notice: DimNotice): void {
    // The transport records a resolved notice as its frame arrives, before the reply resumes.
    if (notice.method === "approval.resolved") {
      const requestId = isRecord(notice.params)
        ? recordString(notice.params, "requestId")
        : undefined;
      const decision = isRecord(notice.params)
        ? recordString(notice.params, "decision")
        : undefined;
      if (requestId !== undefined && (decision === "allow" || decision === "deny")) {
        this.resolvedApprovals.set(requestId, decision);
      }
    }
    Queue.offerUnsafe(this.noticeQueue, notice);
  }

  pushEvent(
    type: string,
    name: string,
    data: Record<string, unknown>,
    parentCallId: string | null = null,
  ): void {
    this.pushSessionEvent(SESSION_ID, type, name, data, parentCallId);
  }

  pushSessionEvent(
    sessionId: string,
    type: string,
    name: string,
    data: Record<string, unknown>,
    parentCallId: string | null = null,
    branchId = "main",
  ): void {
    const sequence = this.nextEvent++;
    this.push({
      method: "session.event",
      params: {
        sessionId,
        branchId,
        event: {
          id: `event-${sequence}`,
          sequence,
          create_at: sequence,
          type,
          name,
          data,
          ...(parentCallId === null ? {} : { parent_call_id: parentCallId }),
        },
      },
    });
  }

  requestsOf(method: string): ReadonlyArray<Record<string, unknown>> {
    return this.requests.filter((entry) => entry.method === method).map((entry) => entry.params);
  }

  private request(
    method: string,
    params: Record<string, unknown>,
  ): Effect.Effect<unknown, DimTransportError | DimRpcError> {
    this.requests.push({ method, params });
    const self = this;
    return Effect.gen(function* () {
      switch (method) {
        case "session.create":
          if (typeof params["appendSystemPrompt"] === "string") {
            self.hostConfigAppend = params["appendSystemPrompt"];
            self.hostConfigVersion = 0;
          }
          return {
            sessionId: SESSION_ID,
            model: { providerId: "fixture", modelId: "fixture" },
            sequence: 1,
          };
        case "session.attach":
          return {
            sessionId: params["sessionId"] ?? SESSION_ID,
            cwd: WORKSPACE,
            model: { providerId: "fixture", modelId: "fixture" },
            createdAt: 1,
            running: self.attachedRunning,
            sequence: 1,
            attachedClients: 1,
            ...(self.attachTitle === null ? {} : { title: self.attachTitle }),
          };
        case "session.permission.get":
          return {
            version: 0,
            policy: {
              preset: self.preset,
              allowedTools: self.allowedTools,
              disallowedTools: self.disallowedTools,
            },
          };
        case "session.permission.update": {
          if (self.failPermissionUpdate) {
            return yield* new DimTransportError({ detail: "permission update failed" });
          }
          const policy = params["policy"] as Record<string, unknown>;
          self.preset = policy["preset"] as "read-only" | "workspace-write" | "full-access";
          return { version: 1, policy };
        }
        case "session.model.preview":
          if (self.failPreview) {
            return yield* new DimTransportError({ detail: "preview failed" });
          }
          return { model: self.defaultModel };
        case "session.model.update":
          if (self.failModelUpdate) {
            return yield* new DimTransportError({ detail: "model update failed" });
          }
          return { model: { providerId: "fixture", modelId: "fixture" }, outcome: "changed" };
        case "session.exec.stop":
          return { task_id: params["taskId"], status: "killed", result: {} };
        case "session.submit": {
          if (self.failSubmit) {
            return yield* new DimTransportError({ detail: "submit failed" });
          }
          const input = self.nextInput++;
          return {
            event: {
              id: `input-${input}`,
              sequence: input,
              create_at: input,
              type: "input",
              name: "message",
              data: {
                submission_id: params["submissionId"],
                user: params["user"],
                mode: params["mode"],
              },
            },
          };
        }
        case "session.stop":
          if (self.failStop) {
            return yield* new DimTransportError({ detail: "stop failed" });
          }
          return {};
        case "session.detach":
        case "session.mcp_temporary.detach":
          return {};
        case "session.mcp_temporary.attach":
          if (self.mcpAttachNever) return yield* Effect.never;
          if (self.mcpAttachDelay !== null) yield* Effect.sleep(self.mcpAttachDelay);
          if (self.failMcpAttach) {
            return yield* new DimTransportError({ detail: "MCP attach failed" });
          }
          if (self.mcpAttachConflicts > 0) {
            self.mcpAttachConflicts -= 1;
            return yield* new DimRpcError({
              method,
              code: -32000,
              appError: "mcp_binding_conflict",
              detail: "Binding id already has different MCP configuration",
            });
          }
          if (self.adoptMcpOnAttach) {
            const sessionId = String(params["sessionId"]);
            const bindingId = String(params["bindingId"]);
            self.pushSessionEvent(sessionId, "context", "configured", {
              tools: [
                {
                  name: "t3_thread_list",
                  source: "mcp",
                  mcp: {
                    serverId: `temporary:${bindingId}:t3`,
                    toolName: "t3_thread_list",
                  },
                },
              ],
            });
          }
          if (self.attachGate !== null) yield* Deferred.succeed(self.attachGate, undefined);
          return {};
        case "session.mcp_temporary.renew":
          if (self.mcpRenewMissing > 0) {
            self.mcpRenewMissing -= 1;
            return yield* new DimRpcError({
              method,
              code: -32000,
              appError: "mcp_binding_missing",
              detail: "Temporary MCP binding is absent; attach it again",
            });
          }
          return {};
        case "session.history":
          return {
            events: self.historyEvents,
            through: self.historyEvents.at(-1)?.sequence ?? 0,
            nextAfter: self.historyEvents.at(-1)?.sequence ?? 0,
            done: true,
          };
        case "session.fork":
          if (self.failFork) {
            return yield* new DimTransportError({ detail: "fork failed" });
          }
          return { sessionId: self.forkSessionId, sequence: 1 };
        case "session.methods":
          return { methods: self.methods.map((name) => ({ name, mutating: false })) };
        case "session.skills":
          if (self.failSkills) {
            return yield* new DimTransportError({ detail: "skills failed" });
          }
          return { skills: self.skills };
        case "session.context.compact": {
          self.pushEvent("context", "compaction-start", { command: 1, through: 1 });
          if (self.compactMode === "completed") {
            self.pushEvent("context", "compaction", { status: "completed", through: 1 });
            return { status: "completed", sequence: 2 };
          }
          if (self.compactMode === "skipped") {
            self.pushEvent("context", "compaction", {
              status: "skipped",
              reason: "small",
              through: 1,
            });
            return { status: "skipped", reason: "small" };
          }
          self.pushEvent("context", "compaction", {
            status: "failed",
            error: "Compacted context does not reduce input.",
            through: 1,
          });
          return yield* new DimTransportError({
            detail: "Compacted context does not reduce input.",
          });
        }
        case "session.question.pending":
          return { branchId: "main", through: 0, batches: self.pendingQuestionBatches };
        case "session.question.respond":
          if (self.failQuestionRespond) {
            return yield* new DimTransportError({ detail: "question respond failed" });
          }
          return {};
        case "approval.respond": {
          const entry = self.approvalResponses.shift();
          if (entry === undefined || entry === null) return {};
          if (!isDimRpcError(entry) && !isDimTransportError(entry)) {
            // The daemon writes the resolved notice before its reply fails (see approval.rs).
            self.push({
              method: "approval.resolved",
              params: {
                sessionId: SESSION_ID,
                branchId: "main",
                requestId: params["requestId"],
                decision: entry.resolved,
              },
            });
            return yield* entry.failure;
          }
          return yield* entry;
        }
        case "session.context.usage":
          if (self.usageGate !== null) {
            yield* Deferred.succeed(self.usageGate, undefined);
            return yield* Effect.never;
          }
          if (self.failUsage) {
            return yield* new DimTransportError({ detail: "usage unavailable" });
          }
          return {
            through: 20,
            contextWindow: 200_000,
            outputTokens: 8_192,
            thresholdTokens: 180_000,
            estimatedInputTokens: 42_000,
            baselineSource: "provider_baseline",
          };
        case "session.rename":
          if (self.failRename) {
            return yield* new DimTransportError({ detail: "rename failed" });
          }
          return {
            title: params["title"],
            titleSource: "manual",
            revision: 1,
          };
        case "session.host_config.get":
          if (self.hostConfigGetNever) return yield* Effect.never;
          return {
            version: self.hostConfigVersion,
            appendSystemPrompt: self.hostConfigChangedElsewhere
              ? "someone else's prompt"
              : self.hostConfigAppend,
          };
        case "session.host_config.update": {
          const previous = params["previousAppendSystemPrompt"];
          if (typeof previous === "string" && previous !== self.hostConfigAppend) {
            return yield* new DimRpcError({
              method,
              code: -32602,
              appError: "invalid_params",
              detail: "previousAppendSystemPrompt does not match",
            });
          }
          if (params["expectedVersion"] !== self.hostConfigVersion) {
            return yield* new DimRpcError({
              method,
              code: -32000,
              appError: "host_config_conflict",
              detail: "host configuration version conflict",
            });
          }
          self.hostConfigAppend = String(params["appendSystemPrompt"] ?? "");
          self.hostConfigVersion += 1;
          return { version: self.hostConfigVersion, appendSystemPrompt: self.hostConfigAppend };
        }
        default:
          return {};
      }
    });
  }
}

const makeFakeDim = Effect.gen(function* () {
  const notices = yield* Queue.unbounded<DimNotice, Cause.Done>();
  const closed = yield* Deferred.make<void>();
  return new FakeDim(notices, closed);
});

const openHarness = (input?: {
  readonly runtimePolicy?: ReturnType<typeof runtimePolicy>;
  readonly modelSelection?: ModelSelection;
  readonly initialNativeThreadId?: string;
  readonly continuations?: Array<ProviderContinuationRequests.ProviderContinuationRequest>;
  readonly features?: ReadonlyArray<string>;
  readonly hostConfigAppend?: string;
  readonly hostConfigVersion?: number;
}) =>
  Effect.gen(function* () {
    const fake = yield* makeFakeDim;
    if (input?.features !== undefined) fake.features = [...input.features];
    if (input?.hostConfigAppend !== undefined) fake.hostConfigAppend = input.hostConfigAppend;
    if (input?.hostConfigVersion !== undefined) fake.hostConfigVersion = input.hostConfigVersion;
    const continuations = input?.continuations;
    const adapter = yield* makeDimAdapter({
      instanceId: INSTANCE_ID,
      connections: { connect: () => Effect.succeed(fake.connection) },
      ...(continuations === undefined
        ? {}
        : {
            continuationRequests: {
              offer: (request) => Effect.sync(() => void continuations.push(request)),
            },
          }),
    });
    const runtime = yield* adapter.openSession({
      threadId: THREAD_ID,
      providerSessionId: PROVIDER_SESSION_ID,
      modelSelection: input?.modelSelection ?? modelSelection(),
      runtimePolicy: input?.runtimePolicy ?? runtimePolicy("full-access"),
      ...(input?.initialNativeThreadId === undefined
        ? {}
        : { initialNativeThreadId: input.initialNativeThreadId }),
    });
    const events = yield* Ref.make<ReadonlyArray<Event>>([]);
    const wake = yield* Queue.unbounded<Event>();
    yield* Stream.runForEach(runtime.events, (event) =>
      Ref.update(events, (existing) => [...existing, event]).pipe(
        Effect.andThen(Queue.offer(wake, event)),
      ),
    ).pipe(Effect.forkScoped);
    const waitFor = (predicate: (event: Event) => boolean) =>
      Effect.gen(function* () {
        while (true) {
          const event = yield* Queue.take(wake);
          if (predicate(event)) return event;
        }
      });
    return { adapter, fake, runtime, events, waitFor };
  });

const ensureThread = (runtime: ProviderAdapter.ProviderAdapterSessionRuntime) =>
  runtime.ensureThread({
    threadId: THREAD_ID,
    modelSelection: modelSelection(),
    runtimePolicy: runtimePolicy("full-access"),
  });

const turnInput = (
  providerThread: OrchestrationV2ProviderThread,
  input?: {
    readonly text?: string;
    readonly runtimeMode?: RuntimeMode;
    readonly modelSelection?: ModelSelection;
    readonly attachments?: ReadonlyArray<ChatAttachment>;
  },
): ProviderAdapter.ProviderAdapterTurnInput => ({
  appThread: { id: THREAD_ID } as OrchestrationV2AppThread,
  threadId: THREAD_ID,
  runId: RunId.make("run-1"),
  runOrdinal: 1,
  providerTurnOrdinal: 1,
  attemptId: RunAttemptId.make("attempt-1"),
  rootNodeId: NodeId.make("node-root"),
  providerThread,
  message: {
    messageId: MessageId.make("message-1"),
    text: input?.text ?? "hello",
    attachments: input?.attachments ?? [],
    createdBy: "user",
    creationSource: "server",
  },
  modelSelection: input?.modelSelection ?? modelSelection(),
  runtimePolicy: runtimePolicy(input?.runtimeMode ?? "full-access"),
});

const imageAttachment = (id: string): ChatAttachment => ({
  type: "image",
  id: ChatAttachmentId.make(id),
  name: `${id}.png`,
  mimeType: "image/png",
  sizeBytes: 4,
});

const writeAttachment = (id: string, bytes: ReadonlyArray<number>) =>
  Effect.gen(function* () {
    const host = yield* ProviderHost.ProviderHost;
    const path = yield* Path.Path;
    const fileSystem = yield* FileSystem.FileSystem;
    yield* fileSystem.writeFile(path.join(host.paths.attachmentsDir, id), Uint8Array.from(bytes));
  });

const isTerminal = (event: Event) => event.type === "turn.terminal";

describe("DimAdapter turn ownership", () => {
  it.effect("ignores another Dim turn's events and binds to the admitted submission", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const thread = yield* ensureThread(harness.runtime);
      yield* harness.runtime.startTurn(turnInput(thread));

      // An orphan turn, such as a dima TUI turn resumed after T3 restarted.
      harness.fake.pushEvent("turn", "start", { turn_id: "orphan" });
      harness.fake.pushEvent("step", "text", {
        turn_id: "orphan",
        request_id: "request-orphan",
        delta: "orphan text",
      });
      harness.fake.pushEvent("turn", "end", {
        turn_id: "orphan",
        status: "completed",
        reason: "end_turn",
      });
      harness.fake.push({
        method: "approval.request",
        params: {
          sessionId: SESSION_ID,
          branchId: "main",
          requestId: "orphan-approval",
          call: { name: "exec", input: { command: "id" } },
          reason: "orphan",
          source: { kind: "tool", turn_id: "orphan" },
        },
      });
      const approval = yield* harness.waitFor((event) => event.type === "runtime_request.updated");
      assert.strictEqual(
        approval.type === "runtime_request.updated"
          ? approval.runtimeRequest.providerTurnId
          : "missing",
        null,
      );

      // Dim admits our submission, then starts the turn that consumes it.
      harness.fake.pushEvent("input", "applied", { input_id: "input-1", mode: "queue" });
      harness.fake.pushEvent("turn", "start", { turn_id: "ours" });
      harness.fake.pushEvent("step", "text", {
        turn_id: "ours",
        request_id: "request-ours",
        delta: "our text",
      });
      harness.fake.pushEvent("turn", "end", {
        turn_id: "ours",
        status: "completed",
        reason: "end_turn",
      });
      yield* harness.waitFor(isTerminal);
      const seen = yield* Ref.get(harness.events);
      const assistantTexts = seen.flatMap((event) =>
        event.type === "message.updated" && event.message.role === "assistant"
          ? [event.message.text]
          : [],
      );
      assert.deepEqual(assistantTexts, ["our text"]);
      assert.strictEqual(seen.filter(isTerminal).length, 1);
      assert.isTrue(
        seen.some(
          (event) =>
            event.type === "provider_turn.updated" &&
            event.providerTurn.nativeTurnRef?.nativeId === "ours",
        ),
      );
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );
});

describe("DimAdapter approvals", () => {
  type ApprovalItem = Extract<OrchestrationV2TurnItem, { type: "approval_request" }>;
  const promptOf = (item: ApprovalItem): string => {
    assert.isDefined(item.prompt);
    return item.prompt!;
  };
  const approvalItem = (event: Event): ApprovalItem | undefined =>
    event.type === "turn_item.updated" && event.turnItem.type === "approval_request"
      ? event.turnItem
      : undefined;

  const askApproval = (
    harness: Awaited<Effect.Success<ReturnType<typeof openHarness>>>,
    input: {
      readonly requestId: string;
      readonly call: { readonly name: string; readonly input: Record<string, unknown> };
      readonly reason?: string;
      readonly env?: string;
      readonly runtimeMode?: RuntimeMode;
    },
  ) =>
    Effect.gen(function* () {
      if (harness.fake.requestsOf("session.submit").length === 0) {
        const runtimeMode = input.runtimeMode ?? "full-access";
        const thread = yield* harness.runtime.ensureThread({
          threadId: THREAD_ID,
          modelSelection: modelSelection(),
          runtimePolicy: runtimePolicy(runtimeMode),
        });
        yield* harness.runtime.startTurn(turnInput(thread, { runtimeMode }));
        harness.fake.pushEvent("input", "applied", { input_id: "input-1", mode: "queue" });
        harness.fake.pushEvent("turn", "start", { turn_id: "ours" });
      }
      harness.fake.push({
        method: "approval.request",
        params: {
          sessionId: SESSION_ID,
          branchId: "main",
          requestId: input.requestId,
          source: { kind: "tool", turn_id: "ours", request_id: "request-1", call_id: "call-1" },
          call: input.call,
          reason: input.reason ?? "Needs a decision",
          ...(input.env === undefined ? {} : { env: input.env }),
        },
      });
      // The card is meant to arrive before the request can be answered.
      const itemEvent = yield* harness.waitFor(
        (event) => approvalItem(event)?.status === "waiting",
      );
      const requestEvent = yield* harness.waitFor(
        (event) =>
          event.type === "runtime_request.updated" && event.runtimeRequest.status === "pending",
      );
      const runtimeRequest =
        requestEvent.type === "runtime_request.updated" ? requestEvent.runtimeRequest : undefined;
      assert.isDefined(runtimeRequest);
      const turnItem = approvalItem(itemEvent);
      assert.isDefined(turnItem);
      return { requestId: runtimeRequest!.id, item: turnItem! };
    });

  const waitNotice = (harness: Awaited<Effect.Success<ReturnType<typeof openHarness>>>) =>
    harness
      .waitFor(
        (event) => event.type === "turn_item.updated" && event.turnItem.type === "system_notice",
      )
      .pipe(
        Effect.map((event) =>
          event.type === "turn_item.updated" && event.turnItem.type === "system_notice"
            ? event.turnItem.message
            : "",
        ),
      );

  const waitSettled = (
    harness: Awaited<Effect.Success<ReturnType<typeof openHarness>>>,
    requestId: string,
  ) =>
    harness
      .waitFor(
        (event) =>
          event.type === "runtime_request.updated" &&
          event.runtimeRequest.id === requestId &&
          event.runtimeRequest.status !== "pending",
      )
      .pipe(
        Effect.map((event) =>
          event.type === "runtime_request.updated" ? event.runtimeRequest : undefined,
        ),
      );

  type DimErrorCode = "invalid_params" | "session_grants_failed";
  const dimError = (detail: string, appError: DimErrorCode) =>
    new DimRpcError({
      method: "approval.respond",
      code: appError === "session_grants_failed" ? -32000 : -32602,
      appError,
      detail,
    });

  it.effect("sends a session grant only for an explicit session choice", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const { requestId, item } = yield* askApproval(harness, {
        requestId: "approval-resource",
        call: {
          name: "request_resource_access",
          input: {
            path: "../sibling",
            kind: "dir",
            mode: "read",
            reason: "Read the sibling checkout",
          },
        },
        reason: "Grant read access to directory /Users/fixture/sibling: Read the sibling checkout",
      });
      assert.strictEqual(item.requestKind, "file-read");
      assert.strictEqual(item.appName, "Dim");
      assert.strictEqual(item.reason, "Read the sibling checkout");
      assert.strictEqual(
        promptOf(item),
        'Read the directory “/Users/fixture/sibling” and everything inside it for the rest of this session. One-time access isn\'t available; to allow, choose "Allow for this session" (in the "…" menu on desktop and web).',
      );
      assert.deepEqual(item.options, [
        {
          decision: "acceptForSession",
          label: "Allow for this session",
          warning:
            "One-time access isn't available. Allowing it grants access for the rest of this session.",
        },
        { decision: "decline", label: "Deny" },
      ]);

      yield* harness.runtime.respondToRuntimeRequest({ requestId, decision: "acceptForSession" });
      assert.deepEqual(harness.fake.requestsOf("approval.respond"), [
        {
          sessionId: SESSION_ID,
          branchId: "main",
          requestId: "approval-resource",
          decision: "allow",
          grantScope: "session",
        },
      ]);
      assert.strictEqual((yield* waitSettled(harness, requestId))?.decision, "acceptForSession");
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("denies a one-tap allow on a resource request instead of granting the session", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const { requestId } = yield* askApproval(harness, {
        requestId: "approval-plain-accept",
        call: {
          name: "request_resource_access",
          input: { path: "../sibling", kind: "file", mode: "read", reason: "Read it" },
        },
        reason: "Grant read access to file /Users/fixture/sibling.txt: Read it",
      });
      yield* harness.runtime.respondToRuntimeRequest({ requestId, decision: "accept" });
      assert.deepEqual(harness.fake.requestsOf("approval.respond"), [
        {
          sessionId: SESSION_ID,
          branchId: "main",
          requestId: "approval-plain-accept",
          decision: "deny",
        },
      ]);
      const settled = yield* waitSettled(harness, requestId);
      assert.strictEqual(settled?.status, "resolved");
      assert.strictEqual(settled?.decision, "decline");
      assert.match(yield* waitNotice(harness), /Choose "Allow for this session"/u);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("denies a resource request without a grant when the user denies", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const { requestId } = yield* askApproval(harness, {
        requestId: "approval-denied",
        call: {
          name: "request_resource_access",
          input: {
            path: "/Users/fixture/notes.md",
            kind: "file",
            mode: "write",
            reason: "Edit notes",
          },
        },
      });
      yield* harness.runtime.respondToRuntimeRequest({ requestId, decision: "decline" });
      assert.deepEqual(harness.fake.requestsOf("approval.respond"), [
        {
          sessionId: SESSION_ID,
          branchId: "main",
          requestId: "approval-denied",
          decision: "deny",
        },
      ]);
      assert.strictEqual((yield* waitSettled(harness, requestId))?.decision, "decline");
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("separates a one-time allow from a session grant on a local read", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      harness.fake.methods.push("session.grants.add");
      const first = yield* askApproval(harness, {
        requestId: "approval-once",
        call: { name: "read", input: { path: "/Users/fixture/outside.txt" } },
      });
      assert.deepEqual(first.item.options, [
        { decision: "accept", label: "Allow once" },
        { decision: "acceptForSession", label: "Allow for this session" },
        { decision: "decline", label: "Deny" },
      ]);
      yield* harness.runtime.respondToRuntimeRequest({
        requestId: first.requestId,
        decision: "accept",
      });

      const second = yield* askApproval(harness, {
        requestId: "approval-session",
        call: { name: "write", input: { path: "/Users/fixture/outside.txt" } },
      });
      // Dim's write grant includes reading, so the session option says both.
      assert.deepEqual(second.item.options, [
        { decision: "accept", label: "Allow once" },
        {
          decision: "acceptForSession",
          label: "Allow for this session",
          warning:
            "Lets Dim read and change “/Users/fixture/outside.txt” for the rest of this session.",
        },
        { decision: "decline", label: "Deny" },
      ]);
      yield* harness.runtime.respondToRuntimeRequest({
        requestId: second.requestId,
        decision: "acceptForSession",
      });
      assert.deepEqual(harness.fake.requestsOf("approval.respond"), [
        {
          sessionId: SESSION_ID,
          branchId: "main",
          requestId: "approval-once",
          decision: "allow",
        },
        {
          sessionId: SESSION_ID,
          branchId: "main",
          requestId: "approval-session",
          decision: "allow",
          grantScope: "session",
        },
      ]);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("allows once, never denies, when an old client asks a session grant of exec", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const { requestId, item } = yield* askApproval(harness, {
        requestId: "approval-exec",
        call: { name: "exec", input: { command: "git status" } },
      });
      assert.deepEqual(item.options, [
        { decision: "accept", label: "Allow once" },
        { decision: "decline", label: "Deny" },
      ]);
      assert.strictEqual(promptOf(item), "git status");
      yield* harness.runtime.respondToRuntimeRequest({
        requestId,
        decision: "acceptForSession",
      });
      assert.deepEqual(harness.fake.requestsOf("approval.respond"), [
        {
          sessionId: SESSION_ID,
          branchId: "main",
          requestId: "approval-exec",
          decision: "allow",
        },
      ]);
      assert.strictEqual(
        yield* waitNotice(harness),
        "Dim has no session-wide grant for this approval, so it was allowed once only.",
      );
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("falls back to a one-time allow when Dim refuses the grant scope", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      harness.fake.methods.push("session.grants.add");
      harness.fake.approvalResponses = [dimError("Invalid request parameters", "invalid_params")];
      const { requestId } = yield* askApproval(harness, {
        requestId: "approval-refused",
        call: { name: "read", input: { path: "/Users/fixture/outside.txt" } },
      });
      yield* harness.runtime.respondToRuntimeRequest({
        requestId,
        decision: "acceptForSession",
      });
      assert.deepEqual(harness.fake.requestsOf("approval.respond"), [
        {
          sessionId: SESSION_ID,
          branchId: "main",
          requestId: "approval-refused",
          decision: "allow",
          grantScope: "session",
        },
        {
          sessionId: SESSION_ID,
          branchId: "main",
          requestId: "approval-refused",
          decision: "allow",
        },
      ]);
      assert.strictEqual((yield* waitSettled(harness, requestId))?.decision, "accept");
      assert.match(yield* waitNotice(harness), /allowed once instead/u);

      const next = yield* askApproval(harness, {
        requestId: "approval-after",
        call: { name: "edit", input: { path: "/Users/fixture/outside.txt" } },
      });
      assert.deepEqual(next.item.options, [
        { decision: "accept", label: "Allow once" },
        { decision: "decline", label: "Deny" },
      ]);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("reads the grant target from Dim's ask without splitting at a colon", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const first = yield* askApproval(harness, {
        requestId: "approval-colon-reason",
        call: {
          name: "request_resource_access",
          input: {
            path: "../nested/b.txt",
            kind: "file",
            mode: "write",
            reason: "Check docs: compare the two editions",
          },
        },
        reason:
          "Grant write access to file /Users/fixture/folder/nested/b.txt: Check docs: compare the two editions",
      });
      assert.match(
        promptOf(first.item),
        /^Read and change “\/Users\/fixture\/folder\/nested\/b\.txt” for/u,
      );
      assert.notMatch(promptOf(first.item), /Check docs/u);
      assert.strictEqual(first.item.reason, "Check docs: compare the two editions");

      // A colon inside the path itself must not split it either.
      const second = yield* askApproval(harness, {
        requestId: "approval-colon-path",
        call: {
          name: "request_resource_access",
          input: {
            path: "/Users/fixture/a: b/file.txt",
            kind: "file",
            mode: "read",
            reason: "why: because",
          },
        },
        reason: "Grant read access to file /Users/fixture/a: b/file.txt: why: because",
      });
      assert.match(promptOf(second.item), /^Read “\/Users\/fixture\/a: b\/file\.txt” for/u);

      // Windows drive paths are grant targets too.
      const windows = yield* askApproval(harness, {
        requestId: "approval-windows",
        call: {
          name: "request_resource_access",
          input: { path: "C:\\Temp\\b.txt", kind: "file", mode: "read", reason: "windows" },
        },
        reason: "Grant read access to file C:\\Temp\\b.txt: windows",
      });
      assert.match(promptOf(windows.item), /^Read “C:\\Temp\\b\.txt” for/u);

      // An ask this code cannot parse is shown whole instead of guessed at.
      const third = yield* askApproval(harness, {
        requestId: "approval-unparsed",
        call: {
          name: "request_resource_access",
          input: { path: "../x.txt", kind: "file", mode: "read", reason: "why" },
        },
        reason: "Grant read access to file /Users/fixture/x.txt: something else",
      });
      assert.match(
        promptOf(third.item),
        /^Grant read access to file \/Users\/fixture\/x\.txt: something else One-time access/u,
      );
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("does not offer a write grant a read-only session would refuse", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness({ runtimePolicy: runtimePolicy("approval-required") });
      const { requestId, item } = yield* askApproval(harness, {
        requestId: "approval-read-only",
        runtimeMode: "approval-required",
        call: {
          name: "request_resource_access",
          input: {
            path: "/Users/fixture/notes.md",
            kind: "file",
            mode: "write",
            reason: "Edit notes",
          },
        },
        reason: "Grant write access to file /Users/fixture/notes.md: Edit notes",
      });
      assert.deepEqual(item.options, [{ decision: "decline", label: "Deny" }]);
      assert.match(promptOf(item), /Supervised \(read-only\)/u);

      yield* harness.runtime.respondToRuntimeRequest({ requestId, decision: "accept" });
      assert.deepEqual(harness.fake.requestsOf("approval.respond"), [
        {
          sessionId: SESSION_ID,
          branchId: "main",
          requestId: "approval-read-only",
          decision: "deny",
        },
      ]);
      assert.strictEqual((yield* waitSettled(harness, requestId))?.decision, "decline");
      assert.match(yield* waitNotice(harness), /Supervised \(read-only\)/u);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("keeps the narrowed answer when T3 redelivers it", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      harness.fake.methods.push("session.grants.add");
      harness.fake.approvalResponses = [
        dimError("Invalid request parameters", "invalid_params"),
        new DimTransportError({ detail: "Dim approval.respond timed out" }),
      ];
      const read = yield* askApproval(harness, {
        requestId: "approval-retry-read",
        call: { name: "read", input: { path: "/Users/fixture/outside.txt" } },
      });
      const failed = yield* harness.runtime
        .respondToRuntimeRequest({ requestId: read.requestId, decision: "acceptForSession" })
        .pipe(Effect.flip);
      assert.strictEqual(failed._tag, "ProviderAdapterRuntimeRequestResponseError");

      // What EffectWorker's retry does: the same answer for the same request.
      yield* harness.runtime.respondToRuntimeRequest({
        requestId: read.requestId,
        decision: "acceptForSession",
      });
      const answered = harness.fake.requestsOf("approval.respond");
      assert.strictEqual(answered.length, 3);
      assert.deepEqual(answered[0]?.["grantScope"], "session");
      assert.isUndefined(answered[1]?.["grantScope"]);
      assert.isUndefined(answered[2]?.["grantScope"]);
      assert.strictEqual((yield* waitSettled(harness, read.requestId))?.decision, "accept");
      assert.match(
        yield* waitNotice(harness),
        /Dim refused the session-wide grant .*allowed once instead/u,
      );
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("does not record an allow Dim never confirmed", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      harness.fake.methods.push("session.grants.add");
      harness.fake.approvalResponses = [
        dimError("Session grants storage is unavailable", "session_grants_failed"),
        dimError("Approval is absent or already resolved", "invalid_params"),
      ];
      const { requestId } = yield* askApproval(harness, {
        requestId: "approval-unconfirmed",
        call: { name: "read", input: { path: "/Users/fixture/outside.txt" } },
      });
      yield* harness.runtime.respondToRuntimeRequest({
        requestId,
        decision: "acceptForSession",
      });
      assert.strictEqual(harness.fake.requestsOf("approval.respond").length, 2);
      const settled = yield* waitSettled(harness, requestId);
      assert.strictEqual(settled?.status, "cancelled");
      assert.isUndefined(settled?.decision);
      assert.match(yield* waitNotice(harness), /couldn't confirm your answer/u);

      const next = yield* askApproval(harness, {
        requestId: "approval-after-save-failure",
        call: { name: "read", input: { path: "/Users/fixture/outside.txt" } },
      });
      assert.isTrue(
        next.item.options?.some((option) => option.decision === "acceptForSession") ?? false,
      );
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("records an answer Dim cancelled as cancelled", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      harness.fake.approvalResponses = [dimError("Approval was cancelled", "invalid_params")];
      const { requestId } = yield* askApproval(harness, {
        requestId: "approval-stopped",
        call: { name: "read", input: { path: "/Users/fixture/outside.txt" } },
      });
      yield* harness.runtime.respondToRuntimeRequest({ requestId, decision: "accept" });
      assert.strictEqual(harness.fake.requestsOf("approval.respond").length, 1);
      const settled = yield* waitSettled(harness, requestId);
      assert.strictEqual(settled?.status, "cancelled");
      assert.isUndefined(settled?.decision);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("never grants a session from acceptAlways", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      harness.fake.methods.push("session.grants.add");
      const read = yield* askApproval(harness, {
        requestId: "approval-always-read",
        call: { name: "read", input: { path: "/Users/fixture/outside.txt" } },
      });
      yield* harness.runtime.respondToRuntimeRequest({
        requestId: read.requestId,
        decision: "acceptAlways",
      });
      assert.strictEqual((yield* waitSettled(harness, read.requestId))?.decision, "accept");
      assert.match(
        yield* waitNotice(harness),
        /Only "Allow for this session" grants Dim a session/u,
      );

      const resource = yield* askApproval(harness, {
        requestId: "approval-always-resource",
        call: {
          name: "request_resource_access",
          input: { path: "../sibling", kind: "dir", mode: "read", reason: "Read it" },
        },
        reason: "Grant read access to directory /Users/fixture/sibling: Read it",
      });
      yield* harness.runtime.respondToRuntimeRequest({
        requestId: resource.requestId,
        decision: "acceptAlways",
      });
      assert.deepEqual(harness.fake.requestsOf("approval.respond"), [
        {
          sessionId: SESSION_ID,
          branchId: "main",
          requestId: "approval-always-read",
          decision: "allow",
        },
        {
          sessionId: SESSION_ID,
          branchId: "main",
          requestId: "approval-always-resource",
          decision: "deny",
        },
      ]);
      assert.strictEqual((yield* waitSettled(harness, resource.requestId))?.decision, "decline");
      assert.match(yield* waitNotice(harness), /Choose "Allow for this session"/u);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("keeps every character of a grant target, including a trailing space", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const resource = yield* askApproval(harness, {
        requestId: "approval-trailing-resource",
        call: {
          name: "request_resource_access",
          input: {
            path: "/Users/fixture/folder: name ",
            kind: "dir",
            mode: "write",
            reason: "why",
          },
        },
        reason: "Grant write access to directory /Users/fixture/folder: name : why",
      });
      assert.match(
        promptOf(resource.item),
        /^Read and change the directory “\/Users\/fixture\/folder: name ” and everything inside it for/u,
      );

      harness.fake.methods.push("session.grants.add");
      const write = yield* askApproval(harness, {
        requestId: "approval-trailing-write",
        call: { name: "write", input: { path: "/Users/fixture/note.txt ", content: "x" } },
      });
      const sessionOption = write.item.options?.find(
        (option) => option.decision === "acceptForSession",
      );
      assert.strictEqual(
        sessionOption?.warning,
        "Lets Dim read and change “/Users/fixture/note.txt ” for the rest of this session.",
      );
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("says an answer may have landed when its reply timed out", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      harness.fake.methods.push("session.grants.add");
      harness.fake.approvalResponses = [
        new DimTransportError({ detail: "Dim approval.respond timed out" }),
      ];
      const { requestId } = yield* askApproval(harness, {
        requestId: "approval-timeout",
        call: { name: "read", input: { path: "/Users/fixture/outside.txt" } },
      });
      const failed = yield* harness.runtime
        .respondToRuntimeRequest({ requestId, decision: "acceptForSession" })
        .pipe(Effect.flip);
      assert.strictEqual(failed._tag, "ProviderAdapterRuntimeRequestResponseError");
      // Dim took the answer while the reply was lost.
      harness.fake.push({
        method: "approval.resolved",
        params: {
          sessionId: SESSION_ID,
          branchId: "main",
          requestId: "approval-timeout",
          decision: "allow",
        },
      });
      yield* harness.runtime.respondToRuntimeRequest({
        requestId,
        decision: "acceptForSession",
      });
      assert.strictEqual(harness.fake.requestsOf("approval.respond").length, 1);
      const settled = yield* waitSettled(harness, requestId);
      assert.strictEqual(settled?.status, "cancelled");
      assert.isUndefined(settled?.decision);
      const notice = yield* waitNotice(harness);
      assert.match(notice, /may already have taken effect/u);
      assert.match(notice, /grant may already be open/u);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("settles a deny Dim already accepted without a second answer", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      harness.fake.approvalResponses = [
        new DimTransportError({ detail: "Dim approval.respond timed out" }),
      ];
      const { requestId } = yield* askApproval(harness, {
        requestId: "approval-lost-deny",
        call: { name: "read", input: { path: "/Users/fixture/outside.txt" } },
      });
      const failed = yield* harness.runtime
        .respondToRuntimeRequest({ requestId, decision: "decline" })
        .pipe(Effect.flip);
      assert.strictEqual(failed._tag, "ProviderAdapterRuntimeRequestResponseError");
      harness.fake.push({
        method: "approval.resolved",
        params: {
          sessionId: SESSION_ID,
          branchId: "main",
          requestId: "approval-lost-deny",
          decision: "deny",
        },
      });
      yield* harness.runtime.respondToRuntimeRequest({ requestId, decision: "decline" });
      assert.strictEqual(harness.fake.requestsOf("approval.respond").length, 1);
      const settled = yield* waitSettled(harness, requestId);
      assert.strictEqual(settled?.status, "resolved");
      assert.strictEqual(settled?.decision, "decline");
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("stops answering once Dim accepted a grant it could not save", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      harness.fake.methods.push("session.grants.add");
      harness.fake.approvalResponses = [
        {
          resolved: "allow",
          failure: dimError("database is locked", "session_grants_failed"),
        },
      ];
      const { requestId } = yield* askApproval(harness, {
        requestId: "approval-save-failed",
        call: { name: "read", input: { path: "/Users/fixture/outside.txt" } },
      });
      yield* harness.runtime.respondToRuntimeRequest({
        requestId,
        decision: "acceptForSession",
      });
      assert.strictEqual(harness.fake.requestsOf("approval.respond").length, 1);
      const settled = yield* waitSettled(harness, requestId);
      assert.strictEqual(settled?.status, "cancelled");
      assert.isUndefined(settled?.decision);
      assert.match(yield* waitNotice(harness), /could not save the session grant/u);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("sends the card before the request that can be answered", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const { requestId, item } = yield* askApproval(harness, {
        requestId: "approval-order",
        call: { name: "read", input: { path: "/Users/fixture/outside.txt" } },
      });
      const seen = yield* Ref.get(harness.events);
      const itemIndex = seen.findIndex(
        (event) => event.type === "turn_item.updated" && event.turnItem.id === item.id,
      );
      const requestIndex = seen.findIndex(
        (event) =>
          event.type === "runtime_request.updated" &&
          event.runtimeRequest.id === requestId &&
          event.runtimeRequest.status === "pending",
      );
      assert.isAtLeast(itemIndex, 0);
      assert.isAbove(requestIndex, itemIndex);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );
});

describe("DimAdapter context usage", () => {
  const completeTurn = (harness: {
    readonly fake: FakeDim;
    readonly runtime: ProviderAdapter.ProviderAdapterSessionRuntime;
    readonly events: Ref.Ref<ReadonlyArray<Event>>;
    readonly waitFor: (predicate: (event: Event) => boolean) => Effect.Effect<Event>;
  }) =>
    Effect.gen(function* () {
      const thread = yield* ensureThread(harness.runtime);
      yield* harness.runtime.startTurn(turnInput(thread));
      harness.fake.pushEvent("input", "applied", { input_id: "input-1", mode: "queue" });
      harness.fake.pushEvent("turn", "start", { turn_id: "ours" });
      harness.fake.pushEvent("turn", "end", {
        turn_id: "ours",
        status: "completed",
        reason: "end_turn",
      });
      yield* harness.waitFor(isTerminal);
      const seen = yield* Ref.get(harness.events);
      const completed = seen
        .filter((event) => event.type === "provider_turn.updated")
        .find((event) => event.providerTurn.status === "completed");
      return {
        usage:
          completed?.type === "provider_turn.updated"
            ? completed.providerTurn.tokenUsage
            : undefined,
        terminal: seen.find(isTerminal),
      };
    });

  it.effect("reports the daemon's context usage on the final turn update", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const { usage } = yield* completeTurn(harness);
      assert.strictEqual(usage?.usedTokens, 42_000);
      assert.strictEqual(usage?.maxTokens, 200_000);
      assert.strictEqual(usage?.outputTokens, 8_192);
      assert.strictEqual(usage?.autoCompactThreshold, 180_000);
      assert.deepEqual(harness.fake.requestsOf("session.context.usage"), [
        { sessionId: SESSION_ID, branchId: "main" },
      ]);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("times out a silent usage read so the turn can finish", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const gate = yield* Deferred.make<void>();
      harness.fake.usageGate = gate;
      const thread = yield* ensureThread(harness.runtime);
      yield* harness.runtime.startTurn(turnInput(thread));
      harness.fake.pushEvent("input", "applied", { input_id: "input-1", mode: "queue" });
      harness.fake.pushEvent("turn", "start", { turn_id: "ours" });
      harness.fake.pushEvent("turn", "end", {
        turn_id: "ours",
        status: "completed",
        reason: "end_turn",
      });
      yield* Deferred.await(gate);
      yield* TestClock.adjust("3 seconds");
      yield* harness.waitFor(isTerminal);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("completes the turn without usage when the probe fails", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      harness.fake.failUsage = true;
      const { usage, terminal } = yield* completeTurn(harness);
      assert.strictEqual(
        terminal?.type === "turn.terminal" ? terminal.status : undefined,
        "completed",
      );
      assert.strictEqual(usage, undefined);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );
});

describe("DimAdapter thread title", () => {
  it.effect("renames the Dim session and ignores a failed rename", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const thread = yield* ensureThread(harness.runtime);
      harness.fake.failRename = true;
      yield* harness.runtime.applyThreadTitle!({ providerThread: thread, title: "Fix the build" });
      harness.fake.failRename = false;
      yield* harness.runtime.applyThreadTitle!({ providerThread: thread, title: "Fix the build" });
      assert.deepEqual(harness.fake.requestsOf("session.rename"), [
        { sessionId: SESSION_ID, title: "Fix the build" },
        { sessionId: SESSION_ID, title: "Fix the build" },
      ]);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );
});

describe("DimAdapter turn start", () => {
  it.effect("clears the turn after a rejected submit so the next turn can start", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const thread = yield* ensureThread(harness.runtime);
      harness.fake.failSubmit = true;
      const failed = yield* harness.runtime.startTurn(turnInput(thread)).pipe(Effect.flip);
      assert.strictEqual(failed._tag, "ProviderAdapterTurnStartError");
      // The orchestrator writes the failed terminal from the real cause; the adapter only resets.
      assert.strictEqual(harness.runtime.providerSession.status, "ready");
      assert.strictEqual(harness.fake.requestsOf("session.submit").length, 1);

      harness.fake.failSubmit = false;
      yield* harness.runtime.startTurn(turnInput(thread));
      assert.strictEqual(harness.fake.requestsOf("session.submit").length, 2);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("refuses an empty message before touching session state", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const thread = yield* ensureThread(harness.runtime);
      const failed = yield* harness.runtime
        .startTurn(turnInput(thread, { text: "" }))
        .pipe(Effect.flip);
      assert.strictEqual(failed._tag, "ProviderAdapterProtocolError");
      assert.strictEqual(harness.fake.requestsOf("session.submit").length, 0);
      assert.strictEqual(harness.runtime.providerSession.status, "ready");
      yield* harness.runtime.startTurn(turnInput(thread));
      assert.strictEqual(harness.fake.requestsOf("session.submit").length, 1);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );
});

describe("DimAdapter runtime policy and model preferences", () => {
  it.effect("creates with the requested preset and effort, then narrows before a turn", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness({
        runtimePolicy: runtimePolicy("full-access"),
        modelSelection: modelSelection("fixture/model", "max"),
      });
      const thread = yield* harness.runtime.ensureThread({
        threadId: THREAD_ID,
        modelSelection: modelSelection("fixture/model", "max"),
        runtimePolicy: runtimePolicy("full-access"),
      });
      const create = harness.fake.requestsOf("session.create")[0]!;
      assert.deepEqual(create["permissionPolicy"], {
        preset: "full-access",
        allowedTools: [],
        disallowedTools: [],
      });
      assert.deepEqual(create["model"], { provider: "fixture", modelId: "model" });
      assert.deepEqual(create["modelPreferences"], { reasoningEffort: "max" });
      assert.strictEqual(create["interactive"], true);

      yield* harness.runtime.startTurn(
        turnInput(thread, {
          runtimeMode: "approval-required",
          modelSelection: {
            ...modelSelection("fixture/other", "low"),
            options: [{ id: "effort", value: "low" }],
          },
        }),
      );
      const order = harness.fake.requests.map((entry) => entry.method);
      const permissionUpdate = order.indexOf("session.permission.update");
      const modelUpdate = order.indexOf("session.model.update");
      const submit = order.indexOf("session.submit");
      assert.isAtLeast(permissionUpdate, 0);
      assert.isAtLeast(modelUpdate, 0);
      assert.isAtLeast(submit, 0);
      assert.isBelow(permissionUpdate, submit);
      assert.isBelow(modelUpdate, submit);
      assert.deepEqual(harness.fake.requestsOf("session.permission.update")[0]!["policy"], {
        preset: "read-only",
        allowedTools: [],
        disallowedTools: [],
      });
      assert.deepEqual(harness.fake.requestsOf("session.model.update")[0]!["modelPreferences"], {
        reasoningEffort: "low",
      });
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("switches back to the daemon's default model explicitly", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness({ modelSelection: modelSelection("fixture/model") });
      const thread = yield* harness.runtime.ensureThread({
        threadId: THREAD_ID,
        modelSelection: modelSelection("fixture/model"),
        runtimePolicy: runtimePolicy("full-access"),
      });
      harness.fake.defaultModel = { providerId: "fixture", modelId: "default-model" };
      yield* harness.runtime.startTurn(
        turnInput(thread, { modelSelection: modelSelection("default") }),
      );
      assert.deepEqual(harness.fake.requestsOf("session.model.preview"), [{ cwd: WORKSPACE }]);
      const update = harness.fake.requestsOf("session.model.update").at(-1)!;
      assert.strictEqual(update["providerId"], "fixture");
      assert.strictEqual(update["modelId"], "default-model");
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("reads the attached session's model before comparing selections", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness({ initialNativeThreadId: SESSION_ID });
      harness.fake.defaultModel = { providerId: "fixture", modelId: "default-model" };
      const thread = yield* harness.runtime.ensureThread({
        threadId: THREAD_ID,
        modelSelection: modelSelection(),
        runtimePolicy: runtimePolicy("full-access"),
        existingProviderThread: attachedThread(SESSION_ID),
      });
      yield* harness.runtime.startTurn(
        turnInput(thread, { modelSelection: modelSelection("default") }),
      );
      assert.deepEqual(harness.fake.requestsOf("session.model.preview"), [{ cwd: WORKSPACE }]);
      const update = harness.fake.requestsOf("session.model.update").at(-1)!;
      assert.strictEqual(update["providerId"], "fixture");
      assert.strictEqual(update["modelId"], "default-model");
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("reports a failed default model preview instead of a silent switch", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness({ modelSelection: modelSelection("fixture/model") });
      const thread = yield* harness.runtime.ensureThread({
        threadId: THREAD_ID,
        modelSelection: modelSelection("fixture/model"),
        runtimePolicy: runtimePolicy("full-access"),
      });
      harness.fake.failPreview = true;
      const failed = yield* harness.runtime
        .startTurn(turnInput(thread, { modelSelection: modelSelection("default") }))
        .pipe(Effect.flip);
      assert.strictEqual(failed._tag, "ProviderAdapterTurnStartError");
      assert.strictEqual(harness.fake.requestsOf("session.submit").length, 0);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("does not submit a turn when the permission change fails", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const thread = yield* ensureThread(harness.runtime);
      harness.fake.failPermissionUpdate = true;
      const failed = yield* harness.runtime
        .startTurn(turnInput(thread, { runtimeMode: "auto-accept-edits" }))
        .pipe(Effect.flip);
      assert.strictEqual(failed._tag, "ProviderAdapterTurnStartError");
      assert.strictEqual(harness.fake.requestsOf("session.submit").length, 0);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("does not submit a turn when the model change fails", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const thread = yield* ensureThread(harness.runtime);
      harness.fake.failModelUpdate = true;
      const failed = yield* harness.runtime
        .startTurn(turnInput(thread, { modelSelection: modelSelection("fixture/other") }))
        .pipe(Effect.flip);
      assert.strictEqual(failed._tag, "ProviderAdapterTurnStartError");
      assert.strictEqual(harness.fake.requestsOf("session.submit").length, 0);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("reapplies the stored preset when a thread is resumed", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const thread = yield* ensureThread(harness.runtime);
      harness.fake.preset = "full-access";
      harness.fake.allowedTools = ["echo", "wait"];
      harness.fake.disallowedTools = ["exec"];
      yield* harness.runtime.resumeThread({
        providerThread: thread,
        modelSelection: modelSelection(),
        runtimePolicy: runtimePolicy("auto-accept-edits"),
      });
      assert.deepEqual(harness.fake.requestsOf("session.permission.update")[0]!["policy"], {
        preset: "workspace-write",
        allowedTools: ["echo", "wait"],
        disallowedTools: ["exec"],
      });
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );
});

describe("DimAdapter questions", () => {
  const askUserInput = () => ({
    questions: [
      {
        id: "q1",
        header: "Pick one",
        question: "Which option?",
        options: [{ label: "Alpha", description: "first" }, { label: "Beta" }],
        multiSelect: false,
        allowCustom: true,
      },
      {
        id: "q2",
        header: "Pick many",
        question: "Which ones?",
        options: [{ label: "One" }, { label: "Two" }],
        multiSelect: true,
        allowCustom: false,
      },
    ],
  });

  const askQuestion = (
    harness: {
      readonly fake: FakeDim;
      readonly runtime: ProviderAdapter.ProviderAdapterSessionRuntime;
    },
    input: ReturnType<typeof askUserInput>,
  ) =>
    Effect.gen(function* () {
      const thread = yield* ensureThread(harness.runtime);
      yield* harness.runtime.startTurn(turnInput(thread));
      harness.fake.pushEvent("input", "applied", { input_id: "input-1", mode: "queue" });
      harness.fake.pushEvent("turn", "start", { turn_id: "ours" });
      harness.fake.pushEvent("step", "tool-call", {
        turn_id: "ours",
        request_id: "request-1",
        calls: [{ id: "call-1", name: "ask_user", input }],
      });
      return thread;
    });

  it.effect("turns an ask_user call into a user_input request and answers it", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      yield* askQuestion(harness, askUserInput());
      const request = yield* harness.waitFor((event) => event.type === "runtime_request.updated");
      const runtimeRequest =
        request.type === "runtime_request.updated" ? request.runtimeRequest : undefined;
      assert.strictEqual(runtimeRequest?.kind, "user_input");
      assert.strictEqual(runtimeRequest?.status, "pending");
      assert.isNotNull(runtimeRequest?.providerTurnId);
      const item = yield* harness.waitFor(
        (event) =>
          event.type === "turn_item.updated" && event.turnItem.type === "user_input_request",
      );
      assert.deepEqual(
        item.type === "turn_item.updated" && item.turnItem.type === "user_input_request"
          ? item.turnItem.questions
          : undefined,
        [
          {
            id: "q1",
            header: "Pick one",
            question: "Which option?",
            options: [
              { label: "Alpha", description: "first", value: "Alpha" },
              { label: "Beta", description: "Beta", value: "Beta" },
            ],
          },
          {
            id: "q2",
            header: "Pick many",
            question: "Which ones?",
            options: [
              { label: "One", description: "One", value: "One" },
              { label: "Two", description: "Two", value: "Two" },
            ],
            multiSelect: true,
            allowCustomAnswer: false,
          },
        ],
      );
      const seen = yield* Ref.get(harness.events);
      assert.isTrue(
        seen.every(
          (event) => event.type !== "turn_item.updated" || event.turnItem.type !== "dynamic_tool",
        ),
      );

      yield* harness.runtime.respondToRuntimeRequest({
        requestId: runtimeRequest!.id,
        answers: { q1: "Beta", q2: ["One", "Two"] },
      });
      assert.deepEqual(harness.fake.requestsOf("session.question.respond"), [
        {
          sessionId: SESSION_ID,
          branchId: "main",
          requestId: "request-1",
          callId: "call-1",
          answers: [
            { questionId: "q1", selected: ["Beta"] },
            { questionId: "q2", selected: ["One", "Two"] },
          ],
        },
      ]);
      const resolved = yield* harness.waitFor(
        (event) =>
          event.type === "runtime_request.updated" && event.runtimeRequest.status === "resolved",
      );
      assert.strictEqual(
        resolved.type === "runtime_request.updated" ? resolved.runtimeRequest.id : undefined,
        runtimeRequest!.id,
      );
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("maps a typed answer to a custom answer", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      yield* askQuestion(harness, askUserInput());
      const request = yield* harness.waitFor((event) => event.type === "runtime_request.updated");
      const requestId =
        request.type === "runtime_request.updated" ? request.runtimeRequest.id : undefined;
      yield* harness.runtime.respondToRuntimeRequest({
        requestId: requestId!,
        answers: { q1: "Something else", q2: ["One"] },
      });
      assert.deepEqual(harness.fake.requestsOf("session.question.respond")[0]!["answers"], [
        { questionId: "q1", selected: [], custom: "Something else" },
        { questionId: "q2", selected: ["One"] },
      ]);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("declines when the response carries no answers", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      yield* askQuestion(harness, askUserInput());
      const request = yield* harness.waitFor((event) => event.type === "runtime_request.updated");
      const requestId =
        request.type === "runtime_request.updated" ? request.runtimeRequest.id : undefined;
      yield* harness.runtime.respondToRuntimeRequest({
        requestId: requestId!,
        decision: "decline",
      });
      assert.deepEqual(harness.fake.requestsOf("session.question.respond"), [
        {
          sessionId: SESSION_ID,
          branchId: "main",
          requestId: "request-1",
          callId: "call-1",
          declined: true,
        },
      ]);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("cancels a question the turn ends without answering", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      yield* askQuestion(harness, askUserInput());
      yield* harness.waitFor((event) => event.type === "runtime_request.updated");
      harness.fake.pushEvent("turn", "end", {
        turn_id: "ours",
        status: "cancelled",
        reason: "interrupted",
      });
      yield* harness.waitFor(isTerminal);
      const seen = yield* Ref.get(harness.events);
      const cancelled = seen.find(
        (event) =>
          event.type === "runtime_request.updated" && event.runtimeRequest.status === "cancelled",
      );
      assert.isDefined(cancelled);
      assert.strictEqual(harness.fake.requestsOf("session.question.respond").length, 0);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("restores pending questions when a thread is resumed", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      harness.fake.pendingQuestionBatches = [
        {
          event_id: "event-1",
          sequence: 1,
          request_id: "request-9",
          calls: [{ id: "call-9", name: "ask_user", input: askUserInput() }],
        },
      ];
      const thread = yield* ensureThread(harness.runtime);
      yield* harness.runtime.resumeThread({
        providerThread: thread,
        modelSelection: modelSelection(),
        runtimePolicy: runtimePolicy("full-access"),
      });
      const request = yield* harness.waitFor((event) => event.type === "runtime_request.updated");
      const runtimeRequest =
        request.type === "runtime_request.updated" ? request.runtimeRequest : undefined;
      assert.strictEqual(runtimeRequest?.kind, "user_input");
      assert.strictEqual(runtimeRequest?.providerTurnId, null);
      assert.deepEqual(harness.fake.requestsOf("session.question.pending"), [
        { sessionId: SESSION_ID, branchId: "main" },
      ]);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );
});

describe("DimAdapter background work", () => {
  const execStarted = (taskId: string) => ({
    turn_id: "ours",
    request_id: "request-1",
    call_id: `call-${taskId}`,
    task_id: taskId,
    description: "fixture wait",
    title: "fixture wait",
    output_path: "/tmp/fixture.log",
  });

  it.effect("tracks background exec beyond the turn that started it", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const thread = yield* ensureThread(harness.runtime);
      yield* harness.runtime.startTurn(turnInput(thread));
      harness.fake.pushEvent("input", "applied", { input_id: "input-1", mode: "queue" });
      harness.fake.pushEvent("turn", "start", { turn_id: "ours" });
      harness.fake.pushEvent("exec", "started", execStarted("task-1"));
      const running = yield* harness.waitFor(
        (event) =>
          event.type === "provider_thread.updated" &&
          (event.providerThread.pendingBackgroundTasks?.length ?? 0) > 0,
      );
      assert.deepEqual(
        running.type === "provider_thread.updated"
          ? running.providerThread.pendingBackgroundTasks
          : undefined,
        [
          {
            kind: "command",
            taskId: "task-1",
            description: "fixture wait",
            nativeItemId: "call-task-1",
          },
        ],
      );
      assert.isTrue(yield* harness.runtime.hasPendingBackgroundWork!);

      harness.fake.pushEvent("turn", "end", {
        turn_id: "ours",
        status: "completed",
        reason: "end_turn",
      });
      yield* harness.waitFor(isTerminal);
      harness.fake.pushEvent("exec", "ended", { task_id: "task-1", status: "completed" });
      yield* harness.waitFor(
        (event) =>
          event.type === "provider_thread.updated" &&
          (event.providerThread.pendingBackgroundTasks?.length ?? 0) === 0,
      );
      assert.isFalse(yield* harness.runtime.hasPendingBackgroundWork!);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("stops a background task through session.exec.stop", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const thread = yield* ensureThread(harness.runtime);
      yield* harness.runtime.startTurn(turnInput(thread));
      harness.fake.pushEvent("input", "applied", { input_id: "input-1", mode: "queue" });
      harness.fake.pushEvent("turn", "start", { turn_id: "ours" });
      harness.fake.pushEvent("exec", "started", execStarted("task-1"));
      yield* harness.waitFor(
        (event) =>
          event.type === "provider_thread.updated" &&
          (event.providerThread.pendingBackgroundTasks?.length ?? 0) > 0,
      );
      yield* harness.runtime.stopTask!({ providerThread: thread, taskId: "task-1" });
      assert.deepEqual(harness.fake.requestsOf("session.exec.stop"), [
        { sessionId: SESSION_ID, branchId: "main", taskId: "task-1" },
      ]);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );
});

describe("DimAdapter stops and the turns Dim starts itself", () => {
  type Harness = Effect.Success<ReturnType<typeof openHarness>>;

  const startOurs = (harness: Harness) =>
    Effect.gen(function* () {
      const thread = yield* ensureThread(harness.runtime);
      yield* harness.runtime.startTurn(turnInput(thread));
      harness.fake.pushEvent("input", "applied", { input_id: "input-1", mode: "queue" });
      harness.fake.pushEvent("turn", "start", { turn_id: "ours" });
      const started = yield* harness.waitFor(
        (event) =>
          event.type === "provider_turn.updated" &&
          event.providerTurn.nativeTurnRef?.nativeId === "ours",
      );
      assert.strictEqual(started.type, "provider_turn.updated");
      const providerTurnId =
        started.type === "provider_turn.updated" ? started.providerTurn.id : undefined;
      return { thread, providerTurnId: providerTurnId! };
    });

  const startBackgroundTask = (harness: Harness, taskId: string) =>
    Effect.gen(function* () {
      harness.fake.pushEvent("exec", "started", {
        turn_id: "ours",
        request_id: "request-1",
        call_id: `call-${taskId}`,
        task_id: taskId,
        title: "cargo check",
      });
      yield* harness.waitFor(
        (event) =>
          event.type === "provider_thread.updated" &&
          (event.providerThread.pendingBackgroundTasks ?? []).some(
            (task) => task.taskId === taskId,
          ),
      );
    });

  const endOurs = (harness: Harness, status: "completed" | "cancelled") =>
    Effect.gen(function* () {
      harness.fake.pushEvent("turn", "end", {
        turn_id: "ours",
        status,
        reason: status === "completed" ? "end_turn" : "interrupted",
      });
      return yield* harness.waitFor(isTerminal);
    });

  /** What Dim does when a background command it ran finishes: post the result, then read it. */
  const pushWake = (fake: FakeDim, text: string) => {
    fake.pushEvent("input", "message", {
      blocks: [{ type: "text", text: '<dim-notification source="exec">done</dim-notification>' }],
      mode: "steer",
    });
    fake.pushEvent("turn", "start", { turn_id: "wake" });
    fake.pushEvent("step", "text", { turn_id: "wake", request_id: "request-wake", delta: text });
  };

  /** Notices are handled in order, so once this one shows, every earlier one has been. */
  const drain = (harness: Harness) =>
    Effect.gen(function* () {
      harness.fake.push({
        method: "session.state",
        params: { sessionId: SESSION_ID, branchId: "main", running: false, stopping: false },
      });
      yield* harness.waitFor(
        (event) =>
          event.type === "provider_session.updated" && event.providerSession.status === "ready",
      );
    });

  const wakeTurnInput = (
    providerThread: OrchestrationV2ProviderThread,
  ): ProviderAdapter.ProviderAdapterTurnInput => ({
    ...turnInput(providerThread),
    runId: RunId.make("run-2"),
    runOrdinal: 2,
    providerTurnOrdinal: 2,
    attemptId: RunAttemptId.make("attempt-2"),
    message: {
      messageId: MessageId.make("message-wake"),
      text: "Background activity updated",
      attachments: [],
      createdBy: "agent",
      creationSource: "provider",
    },
  });

  it.effect("shows a turn Dim starts after an interrupt as T3's run, without resubmitting", () =>
    Effect.gen(function* () {
      const continuations: Array<ProviderContinuationRequests.ProviderContinuationRequest> = [];
      const harness = yield* openHarness({ continuations });
      const { thread, providerTurnId } = yield* startOurs(harness);
      yield* harness.runtime.interruptTurn({ providerThread: thread, providerTurnId });
      const interrupted = yield* endOurs(harness, "cancelled");
      assert.strictEqual(
        interrupted.type === "turn.terminal" ? interrupted.status : undefined,
        "interrupted",
      );

      pushWake(harness.fake, "the build passed");
      yield* drain(harness);
      assert.strictEqual(continuations.length, 1);
      const wake = continuations[0]!;
      assert.strictEqual(wake.delivery, "adapter_buffered");
      assert.strictEqual(wake.threadId, THREAD_ID);
      assert.strictEqual(wake.providerThreadId, thread.id);
      assert.isTrue(Option.isSome(yield* wake.dispatchIfCurrent!(Effect.void)));

      yield* harness.runtime.startTurn(wakeTurnInput(thread));
      harness.fake.pushEvent("step", "text", {
        turn_id: "wake",
        request_id: "request-wake",
        delta: ", so I opened the PR",
      });
      harness.fake.pushEvent("turn", "end", {
        turn_id: "wake",
        status: "completed",
        reason: "end_turn",
      });
      const ended = yield* harness.waitFor(isTerminal);
      assert.strictEqual(ended.type === "turn.terminal" ? ended.status : undefined, "completed");

      const seen = yield* Ref.get(harness.events);
      const wakeTurn = seen.find(
        (event) =>
          event.type === "provider_turn.updated" &&
          event.providerTurn.nativeTurnRef?.nativeId === "wake",
      );
      assert.isDefined(wakeTurn);
      assert.strictEqual(
        ended.type === "turn.terminal" ? ended.providerTurnId : undefined,
        wakeTurn?.type === "provider_turn.updated" ? wakeTurn.providerTurn.id : undefined,
      );
      const replies = seen.flatMap((event) =>
        event.type === "message.updated" && event.message.role === "assistant"
          ? [event.message.text]
          : [],
      );
      assert.strictEqual(replies.at(-1), "the build passed, so I opened the PR");
      assert.strictEqual(harness.fake.requestsOf("session.submit").length, 1);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("a Stop stops the turn, then the background tasks that would wake Dim", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const { thread, providerTurnId } = yield* startOurs(harness);
      yield* startBackgroundTask(harness, "task-1");
      yield* harness.runtime.interruptTurn({
        providerThread: thread,
        providerTurnId,
        requestRuntimeRestart: true,
      });
      assert.deepEqual(
        harness.fake.requests
          .filter(
            (entry) => entry.method === "session.stop" || entry.method === "session.exec.stop",
          )
          .map((entry) => entry.method),
        ["session.stop", "session.exec.stop"],
      );
      assert.deepEqual(harness.fake.requestsOf("session.exec.stop"), [
        { sessionId: SESSION_ID, branchId: "main", taskId: "task-1" },
      ]);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("a Stop after the turn settled still stops its background tasks", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const { thread, providerTurnId } = yield* startOurs(harness);
      yield* startBackgroundTask(harness, "task-1");
      yield* endOurs(harness, "completed");
      yield* harness.runtime.interruptTurn({
        providerThread: thread,
        providerTurnId,
        requestRuntimeRestart: true,
      });
      assert.deepEqual(harness.fake.requestsOf("session.exec.stop"), [
        { sessionId: SESSION_ID, branchId: "main", taskId: "task-1" },
      ]);
      assert.strictEqual(harness.fake.requestsOf("session.stop").length, 0);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("an interrupt that keeps the runtime leaves background tasks running", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const { thread, providerTurnId } = yield* startOurs(harness);
      yield* startBackgroundTask(harness, "task-1");
      yield* harness.runtime.interruptTurn({ providerThread: thread, providerTurnId });
      assert.strictEqual(harness.fake.requestsOf("session.stop").length, 1);
      assert.strictEqual(harness.fake.requestsOf("session.exec.stop").length, 0);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("a Stop stops and drops a turn Dim started that T3 has not shown yet", () =>
    Effect.gen(function* () {
      const continuations: Array<ProviderContinuationRequests.ProviderContinuationRequest> = [];
      const harness = yield* openHarness({ continuations });
      const { thread, providerTurnId } = yield* startOurs(harness);
      yield* endOurs(harness, "completed");
      pushWake(harness.fake, "reading the result");
      yield* drain(harness);
      assert.strictEqual(continuations.length, 1);

      yield* harness.runtime.interruptTurn({
        providerThread: thread,
        providerTurnId,
        requestRuntimeRestart: true,
      });
      assert.deepEqual(harness.fake.requestsOf("session.stop"), [
        { sessionId: SESSION_ID, branchId: "main", reason: "User requested stop" },
      ]);
      assert.isTrue(Option.isNone(yield* continuations[0]!.dispatchIfCurrent!(Effect.void)));

      // A run dispatched before the Stop has nothing left to show.
      yield* harness.runtime.startTurn(wakeTurnInput(thread));
      const ended = yield* harness.waitFor(isTerminal);
      assert.strictEqual(ended.type === "turn.terminal" ? ended.status : undefined, "cancelled");
      assert.strictEqual(harness.fake.requestsOf("session.submit").length, 1);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("a stop Dim refuses fails the interrupt", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const { thread, providerTurnId } = yield* startOurs(harness);
      harness.fake.failStop = true;
      const failed = yield* harness.runtime
        .interruptTurn({ providerThread: thread, providerTurnId, requestRuntimeRestart: true })
        .pipe(Effect.flip);
      assert.strictEqual(failed._tag, "ProviderAdapterInterruptError");
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("a deferred stop Dim refuses leaves the session's events flowing", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const thread = yield* ensureThread(harness.runtime);
      yield* harness.runtime.startTurn(turnInput(thread));
      const started = yield* harness.waitFor((event) => event.type === "provider_turn.updated");
      const providerTurnId =
        started.type === "provider_turn.updated" ? started.providerTurn.id : undefined;
      yield* harness.runtime.interruptTurn({
        providerThread: thread,
        providerTurnId: providerTurnId!,
      });
      harness.fake.failStop = true;
      harness.fake.pushEvent("input", "applied", { input_id: "input-1", mode: "queue" });
      harness.fake.pushEvent("turn", "start", { turn_id: "ours" });
      yield* endOurs(harness, "cancelled");
      assert.strictEqual(harness.fake.requestsOf("session.stop").length, 1);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );
});

describe("DimAdapter streaming", () => {
  it.effect("coalesces deltas into one final assistant message before the clock advances", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const thread = yield* ensureThread(harness.runtime);
      yield* harness.runtime.startTurn(turnInput(thread));
      harness.fake.pushEvent("input", "applied", { input_id: "input-1", mode: "queue" });
      harness.fake.pushEvent("turn", "start", { turn_id: "turn-1" });
      for (const delta of ["one ", "two ", "three"]) {
        harness.fake.pushEvent("step", "text", {
          turn_id: "turn-1",
          request_id: "request-1",
          delta,
        });
      }
      harness.fake.pushEvent("step", "model-output-end", {
        turn_id: "turn-1",
        request_id: "request-1",
        status: "completed",
        finish_reason: "end_turn",
      });
      harness.fake.pushEvent("turn", "end", {
        turn_id: "turn-1",
        status: "completed",
        reason: "end_turn",
      });
      yield* harness.waitFor(isTerminal);
      const messages = (yield* Ref.get(harness.events)).flatMap((event) =>
        event.type === "message.updated" && event.message.role === "assistant"
          ? [event.message]
          : [],
      );
      assert.strictEqual(messages.length, 1);
      assert.strictEqual(messages[0]!.text, "one two three");
      assert.isFalse(messages[0]!.streaming);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("flushes again after the clock advances", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const thread = yield* ensureThread(harness.runtime);
      yield* harness.runtime.startTurn(turnInput(thread));
      harness.fake.pushEvent("input", "applied", { input_id: "input-1", mode: "queue" });
      harness.fake.pushEvent("turn", "start", { turn_id: "turn-1" });
      harness.fake.pushEvent("step", "text", {
        turn_id: "turn-1",
        request_id: "request-1",
        delta: "first ",
      });
      harness.fake.pushEvent("step", "text", {
        turn_id: "turn-1",
        request_id: "request-1",
        delta: "second",
      });
      yield* TestClock.adjust("50 millis");
      yield* harness.waitFor(
        (event) =>
          event.type === "message.updated" &&
          event.message.role === "assistant" &&
          event.message.text === "first second",
      );
      harness.fake.pushEvent("step", "text", {
        turn_id: "turn-1",
        request_id: "request-1",
        delta: " third",
      });
      yield* TestClock.adjust("50 millis");
      yield* harness.waitFor(
        (event) =>
          event.type === "message.updated" &&
          event.message.role === "assistant" &&
          event.message.text === "first second third",
      );
      harness.fake.pushEvent("step", "model-output-end", {
        turn_id: "turn-1",
        request_id: "request-1",
        status: "completed",
        finish_reason: "end_turn",
      });
      harness.fake.pushEvent("turn", "end", {
        turn_id: "turn-1",
        status: "completed",
        reason: "end_turn",
      });
      yield* harness.waitFor(isTerminal);
      const streaming = (yield* Ref.get(harness.events)).filter(
        (event) =>
          event.type === "message.updated" &&
          event.message.role === "assistant" &&
          event.message.streaming,
      );
      assert.isAtLeast(streaming.length, 2);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  const pushProgress = (
    harness: { readonly fake: FakeDim },
    params: {
      readonly requestId: string;
      readonly text?: string;
      readonly textOffset?: number;
      readonly thinking?: string;
      readonly thinkingOffset?: number;
    },
  ) =>
    harness.fake.push({
      method: "session.model.progress",
      params: {
        sessionId: SESSION_ID,
        branchId: "main",
        turnId: "turn-1",
        text: "",
        textOffset: 0,
        thinking: "",
        thinkingOffset: 0,
        tools: [],
        ...params,
      },
    });

  const assistantMessages = (events: ReadonlyArray<Event>) =>
    events.flatMap((event) =>
      event.type === "message.updated" && event.message.role === "assistant" ? [event.message] : [],
    );

  it.effect("streams text that step/text has not committed yet", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const thread = yield* ensureThread(harness.runtime);
      yield* harness.runtime.startTurn(turnInput(thread));
      harness.fake.pushEvent("input", "applied", { input_id: "input-1", mode: "queue" });
      harness.fake.pushEvent("turn", "start", { turn_id: "turn-1" });
      pushProgress(harness, { requestId: "request-1", text: "live text" });
      yield* TestClock.adjust("60 millis");
      const progress = yield* harness.waitFor(
        (event) => event.type === "message.updated" && event.message.role === "assistant",
      );
      assert.strictEqual(
        progress.type === "message.updated" ? progress.message.text : undefined,
        "live text",
      );
      assert.isTrue(progress.type === "message.updated" ? progress.message.streaming : false);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("puts committed text before the live tail without repeating it", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const thread = yield* ensureThread(harness.runtime);
      yield* harness.runtime.startTurn(turnInput(thread));
      harness.fake.pushEvent("input", "applied", { input_id: "input-1", mode: "queue" });
      harness.fake.pushEvent("turn", "start", { turn_id: "turn-1" });
      harness.fake.pushEvent("step", "text", {
        turn_id: "turn-1",
        request_id: "request-1",
        delta: "ab",
      });
      pushProgress(harness, { requestId: "request-1", text: "cd", textOffset: 2 });
      yield* TestClock.adjust("60 millis");
      yield* harness.waitFor(
        (event) =>
          event.type === "message.updated" &&
          event.message.role === "assistant" &&
          event.message.text === "abcd",
      );
      harness.fake.pushEvent("step", "text", {
        turn_id: "turn-1",
        request_id: "request-1",
        delta: "cd",
      });
      pushProgress(harness, { requestId: "request-1", text: "ef", textOffset: 4 });
      yield* TestClock.adjust("60 millis");
      yield* harness.waitFor(
        (event) =>
          event.type === "message.updated" &&
          event.message.role === "assistant" &&
          event.message.text === "abcdef",
      );
      harness.fake.pushEvent("step", "text", {
        turn_id: "turn-1",
        request_id: "request-1",
        delta: "ef",
      });
      harness.fake.pushEvent("step", "model-output-end", {
        turn_id: "turn-1",
        request_id: "request-1",
        status: "completed",
        finish_reason: "end_turn",
      });
      harness.fake.pushEvent("turn", "end", {
        turn_id: "turn-1",
        status: "completed",
        reason: "end_turn",
      });
      yield* harness.waitFor(isTerminal);
      const messages = assistantMessages(yield* Ref.get(harness.events));
      assert.strictEqual(messages.at(-1)?.text, "abcdef");
      assert.isFalse(messages.at(-1)?.streaming);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("counts progress offsets in Unicode scalars", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const thread = yield* ensureThread(harness.runtime);
      yield* harness.runtime.startTurn(turnInput(thread));
      harness.fake.pushEvent("input", "applied", { input_id: "input-1", mode: "queue" });
      harness.fake.pushEvent("turn", "start", { turn_id: "turn-1" });
      harness.fake.pushEvent("step", "text", {
        turn_id: "turn-1",
        request_id: "request-1",
        delta: "🙂",
      });
      pushProgress(harness, { requestId: "request-1", text: "ok", textOffset: 1 });
      yield* TestClock.adjust("60 millis");
      yield* harness.waitFor(
        (event) =>
          event.type === "message.updated" &&
          event.message.role === "assistant" &&
          event.message.text === "🙂ok",
      );
      harness.fake.pushEvent("step", "text", {
        turn_id: "turn-1",
        request_id: "request-1",
        delta: "ok",
      });
      harness.fake.pushEvent("step", "model-output-end", {
        turn_id: "turn-1",
        request_id: "request-1",
        status: "completed",
        finish_reason: "end_turn",
      });
      harness.fake.pushEvent("turn", "end", {
        turn_id: "turn-1",
        status: "completed",
        reason: "end_turn",
      });
      yield* harness.waitFor(isTerminal);
      const messages = assistantMessages(yield* Ref.get(harness.events));
      assert.strictEqual(messages.at(-1)?.text, "🙂ok");
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );
});

const waitForEvent = (events: Queue.Queue<Event>, predicate: (event: Event) => boolean) =>
  Effect.gen(function* () {
    while (true) {
      const event = yield* Queue.take(events);
      if (predicate(event)) return event;
    }
  });

describe("DimAdapter close", () => {
  it.effect("stops a T3-owned running turn when the session scope closes", () =>
    Effect.gen(function* () {
      const fake = yield* makeFakeDim;
      const adapter = yield* makeDimAdapter({
        instanceId: INSTANCE_ID,
        connections: { connect: () => Effect.succeed(fake.connection) },
      });
      const release = yield* Deferred.make<void>();
      const running = yield* Deferred.make<void>();
      const fiber = yield* Effect.scoped(
        Effect.gen(function* () {
          const runtime = yield* adapter.openSession({
            threadId: THREAD_ID,
            providerSessionId: PROVIDER_SESSION_ID,
            modelSelection: modelSelection(),
            runtimePolicy: runtimePolicy("full-access"),
          });
          const events = yield* Queue.unbounded<Event>();
          yield* Stream.runForEach(runtime.events, (event) => Queue.offer(events, event)).pipe(
            Effect.forkScoped,
          );
          const thread = yield* ensureThread(runtime);
          yield* runtime.startTurn(turnInput(thread));
          fake.pushEvent("input", "applied", { input_id: "input-1", mode: "queue" });
          fake.pushEvent("turn", "start", { turn_id: "turn-1" });
          yield* waitForEvent(
            events,
            (event) =>
              event.type === "provider_turn.updated" &&
              event.providerTurn.nativeTurnRef?.nativeId === "turn-1",
          );
          yield* Deferred.succeed(running, undefined);
          yield* Deferred.await(release);
        }),
      ).pipe(Effect.provide(layers), Effect.forkScoped);
      yield* Deferred.await(running);
      yield* Deferred.succeed(release, undefined);
      yield* Fiber.join(fiber);
      assert.deepEqual(fake.requestsOf("session.stop"), [
        { sessionId: SESSION_ID, branchId: "main", reason: "T3 closed the session" },
      ]);
    }).pipe(Effect.provide(layers)),
  );

  it.effect("does not stop a turn that never reached Dim", () =>
    Effect.gen(function* () {
      const fake = yield* makeFakeDim;
      const adapter = yield* makeDimAdapter({
        instanceId: INSTANCE_ID,
        connections: { connect: () => Effect.succeed(fake.connection) },
      });
      const release = yield* Deferred.make<void>();
      const started = yield* Deferred.make<void>();
      const fiber = yield* Effect.scoped(
        Effect.gen(function* () {
          const runtime = yield* adapter.openSession({
            threadId: THREAD_ID,
            providerSessionId: PROVIDER_SESSION_ID,
            modelSelection: modelSelection(),
            runtimePolicy: runtimePolicy("full-access"),
          });
          const thread = yield* ensureThread(runtime);
          yield* runtime.startTurn(turnInput(thread));
          yield* Deferred.succeed(started, undefined);
          yield* Deferred.await(release);
        }),
      ).pipe(Effect.provide(layers), Effect.forkScoped);
      yield* Deferred.await(started);
      yield* Deferred.succeed(release, undefined);
      yield* Fiber.join(fiber);
      assert.strictEqual(fake.requestsOf("session.stop").length, 0);
    }).pipe(Effect.provide(layers)),
  );
});

const providerTurnStub = (
  providerThreadId: OrchestrationV2ProviderThread["id"],
  nativeTurnId: string,
): OrchestrationV2ProviderTurn => ({
  id: ProviderTurnId.make(`provider-turn:${nativeTurnId}`),
  providerThreadId,
  nodeId: NodeId.make(`node:${nativeTurnId}`),
  runAttemptId: null,
  nativeTurnRef: { driver: DIM_PROVIDER, nativeId: nativeTurnId, strength: "strong" },
  ordinal: 1,
  status: "completed",
  startedAt: DateTime.nowUnsafe(),
  completedAt: DateTime.nowUnsafe(),
});

describe("DimAdapter import", () => {
  const importedThread = (nativeId: string): OrchestrationV2ProviderThread => ({
    id: ProviderThreadId.make("provider-thread-imported"),
    driver: DIM_PROVIDER,
    providerInstanceId: INSTANCE_ID,
    providerSessionId: PROVIDER_SESSION_ID,
    appThreadId: THREAD_ID,
    ownerNodeId: null,
    nativeThreadRef: { driver: DIM_PROVIDER, nativeId, strength: "strong" },
    nativeConversationHeadRef: null,
    status: "idle",
    firstRunOrdinal: null,
    lastRunOrdinal: null,
    handoffIds: [],
    forkedFrom: null,
    pendingBackgroundTasks: [],
    createdAt: DateTime.nowUnsafe(),
    updatedAt: DateTime.nowUnsafe(),
  });

  it.effect("reads a snapshot for a session opened for import", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness({ initialNativeThreadId: SESSION_ID });
      harness.fake.historyEvents = [
        {
          id: "e1",
          sequence: 1,
          create_at: 1,
          type: "input",
          name: "message",
          data: {
            submission_id: "submission-1",
            user: { content: [{ type: "text", text: "hello from dim" }] },
          },
        },
      ];
      const snapshot = yield* harness.runtime.readThreadSnapshot({
        providerThread: importedThread(SESSION_ID),
      });
      assert.deepEqual(
        snapshot.messages.map((message) => ({ role: message.role, text: message.text })),
        [{ role: "user", text: "hello from dim" }],
      );
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );
});

describe("DimAdapter host instructions", () => {
  const offerT3Mcp = (options?: {
    readonly subagent?: boolean;
    readonly capabilities?: ReadonlyArray<string>;
    readonly authorizationHeader?: string;
  }) =>
    Effect.gen(function* () {
      const mcp = yield* McpProviderSessions.McpProviderSessions;
      yield* mcp.set({
        environmentId: EnvironmentId.make("env-test"),
        threadId: THREAD_ID,
        providerSessionId: PROVIDER_SESSION_ID,
        providerInstanceId: INSTANCE_ID,
        endpoint: "http://127.0.0.1:1234/mcp",
        authorizationHeader: options?.authorizationHeader ?? "Bearer test",
        browserToolsAvailable: true,
        capabilities: new Set(options?.capabilities ?? ["orchestration", "preview", "device"]),
        ...(options?.subagent === true ? { subagent: true } : {}),
      });
    });

  const ensureExistingThread = (
    runtime: ProviderAdapter.ProviderAdapterSessionRuntime,
    providerThread: OrchestrationV2ProviderThread,
  ) =>
    runtime.ensureThread({
      threadId: THREAD_ID,
      modelSelection: modelSelection(),
      runtimePolicy: runtimePolicy("full-access"),
      existingProviderThread: providerThread,
    });

  const withHostConfig = (harness: { readonly fake: FakeDim }) =>
    Effect.sync(() => void harness.fake.features.push("session.host_config.update.instructions"));

  it.effect("adds T3's tool guidance to a new session once its MCP server mounts", () =>
    Effect.gen(function* () {
      yield* offerT3Mcp();
      const harness = yield* openHarness();
      yield* withHostConfig(harness);
      yield* ensureThread(harness.runtime);

      const baseline = String(harness.fake.requestsOf("session.create")[0]!["appendSystemPrompt"]);
      assert.include(baseline, "<runtime_info>");
      assert.notInclude(baseline, "T3 Code orchestration");
      assert.notInclude(baseline, "pull_request_linking");
      assert.isDefined(dimInstructionsWrittenByT3(baseline));

      const update = harness.fake.requestsOf("session.host_config.update")[0]!;
      const instructions = String(update["appendSystemPrompt"]);
      assert.include(instructions, "## T3 Code orchestration");
      assert.include(instructions, "## T3 Code browser");
      assert.include(instructions, "## T3 Code devices");
      assert.include(instructions, "pull_request_linking");
      assert.strictEqual(update["previousAppendSystemPrompt"], baseline);
      assert.isDefined(dimInstructionsWrittenByT3(instructions));
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("drops each section whose permission is off", () =>
    Effect.gen(function* () {
      yield* offerT3Mcp({ capabilities: ["orchestration"] });
      const harness = yield* openHarness();
      yield* withHostConfig(harness);
      yield* ensureThread(harness.runtime);

      const instructions = String(
        harness.fake.requestsOf("session.host_config.update")[0]!["appendSystemPrompt"],
      );
      assert.include(instructions, "## T3 Code orchestration");
      assert.notInclude(instructions, "## T3 Code browser");
      assert.notInclude(instructions, "## T3 Code devices");
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("keeps the creation-time block when the MCP binding fails", () =>
    Effect.gen(function* () {
      yield* offerT3Mcp();
      const harness = yield* openHarness();
      yield* withHostConfig(harness);
      harness.fake.failMcpAttach = true;
      yield* ensureThread(harness.runtime);

      const baseline = String(harness.fake.requestsOf("session.create")[0]!["appendSystemPrompt"]);
      assert.include(baseline, "<runtime_info>");
      assert.notInclude(baseline, "T3 Code orchestration");
      assert.lengthOf(harness.fake.requestsOf("session.host_config.get"), 0);
      assert.lengthOf(harness.fake.requestsOf("session.host_config.update"), 0);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("does not write instructions into an imported session", () =>
    Effect.gen(function* () {
      yield* offerT3Mcp();
      const harness = yield* openHarness({ initialNativeThreadId: SESSION_ID });
      yield* withHostConfig(harness);
      yield* ensureThread(harness.runtime);

      assert.lengthOf(harness.fake.requestsOf("session.create"), 0);
      assert.lengthOf(harness.fake.requestsOf("session.host_config.update"), 0);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("updates T3's own instructions when a reopened session lost browser access", () =>
    Effect.gen(function* () {
      yield* offerT3Mcp();
      const first = yield* openHarness();
      yield* withHostConfig(first);
      yield* ensureThread(first.runtime);
      const full = first.fake.hostConfigAppend;
      assert.include(full, "## T3 Code browser");
      assert.isDefined(dimInstructionsWrittenByT3(full));

      yield* offerT3Mcp({ capabilities: ["orchestration"] });
      const second = yield* openHarness({
        initialNativeThreadId: SESSION_ID,
        hostConfigAppend: full,
        hostConfigVersion: first.fake.hostConfigVersion,
      });
      yield* withHostConfig(second);
      yield* ensureThread(second.runtime);

      const instructions = String(
        second.fake.requestsOf("session.host_config.update")[0]!["appendSystemPrompt"],
      );
      assert.include(instructions, "## T3 Code orchestration");
      assert.notInclude(instructions, "## T3 Code browser");
      assert.notInclude(instructions, "## T3 Code devices");
      assert.isDefined(dimInstructionsWrittenByT3(instructions));
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("removes T3's sections when a reopened session cannot mount its tools", () =>
    Effect.gen(function* () {
      yield* offerT3Mcp();
      const first = yield* openHarness();
      yield* withHostConfig(first);
      yield* ensureThread(first.runtime);
      const full = first.fake.hostConfigAppend;

      const second = yield* openHarness({
        initialNativeThreadId: SESSION_ID,
        hostConfigAppend: full,
        hostConfigVersion: first.fake.hostConfigVersion,
      });
      yield* withHostConfig(second);
      second.fake.failMcpAttach = true;
      yield* ensureThread(second.runtime);

      const instructions = String(
        second.fake.requestsOf("session.host_config.update")[0]!["appendSystemPrompt"],
      );
      assert.include(instructions, "<runtime_info>");
      assert.notInclude(instructions, "T3 Code orchestration");
      assert.notInclude(instructions, "pull_request_linking");
      assert.isDefined(dimInstructionsWrittenByT3(instructions));
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("leaves another client's append prompt alone", () =>
    Effect.gen(function* () {
      yield* offerT3Mcp();
      const harness = yield* openHarness({
        initialNativeThreadId: SESSION_ID,
        hostConfigAppend: "another client's prompt",
        hostConfigVersion: 3,
      });
      yield* withHostConfig(harness);
      yield* ensureThread(harness.runtime);

      assert.lengthOf(harness.fake.requestsOf("session.host_config.get"), 1);
      assert.lengthOf(harness.fake.requestsOf("session.host_config.update"), 0);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("does not tell a delegated child it can watch pull requests", () =>
    Effect.gen(function* () {
      yield* offerT3Mcp({ subagent: true });
      const harness = yield* openHarness();
      yield* withHostConfig(harness);
      yield* ensureThread(harness.runtime);

      const instructions = String(
        harness.fake.requestsOf("session.host_config.update")[0]!["appendSystemPrompt"],
      );
      assert.include(instructions, "## T3 Code orchestration");
      assert.notInclude(instructions, "watch_pull_request");
      assert.notInclude(instructions, "<pull_request_linking>");
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("does not hold the first message on a silent host config read", () =>
    Effect.gen(function* () {
      yield* offerT3Mcp();
      const harness = yield* openHarness();
      yield* withHostConfig(harness);
      harness.fake.hostConfigGetNever = true;

      const pending = yield* Effect.forkChild(ensureThread(harness.runtime));
      yield* TestClock.adjust("1 second");
      const thread = yield* Fiber.join(pending);
      yield* harness.runtime.startTurn(turnInput(thread));

      assert.isAtLeast(harness.fake.requestsOf("session.submit").length, 1);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("leaves a daemon without host config updates on the creation-time block", () =>
    Effect.gen(function* () {
      yield* offerT3Mcp();
      const harness = yield* openHarness();
      yield* ensureThread(harness.runtime);

      const baseline = String(harness.fake.requestsOf("session.create")[0]!["appendSystemPrompt"]);
      assert.include(baseline, "<runtime_info>");
      assert.lengthOf(harness.fake.requestsOf("session.host_config.update"), 0);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("leaves a session alone after anyone edits inside T3's text", () =>
    Effect.gen(function* () {
      yield* offerT3Mcp();
      const first = yield* openHarness();
      yield* withHostConfig(first);
      yield* ensureThread(first.runtime);
      const edited = first.fake.hostConfigAppend.replace(
        "</pull_request_linking>",
        "MYNOTE: wait for review.\n</pull_request_linking>",
      );
      assert.notStrictEqual(edited, first.fake.hostConfigAppend);
      assert.isUndefined(dimInstructionsWrittenByT3(edited));

      const second = yield* openHarness({
        initialNativeThreadId: SESSION_ID,
        hostConfigAppend: edited,
        hostConfigVersion: first.fake.hostConfigVersion + 1,
      });
      yield* withHostConfig(second);
      yield* ensureThread(second.runtime);

      assert.lengthOf(second.fake.requestsOf("session.host_config.update"), 0);
      assert.strictEqual(second.fake.hostConfigAppend, edited);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("sends no config request on a turn that changes nothing", () =>
    Effect.gen(function* () {
      yield* offerT3Mcp();
      const harness = yield* openHarness();
      yield* withHostConfig(harness);
      const thread = yield* ensureThread(harness.runtime);
      assert.lengthOf(harness.fake.requestsOf("session.host_config.get"), 1);
      assert.lengthOf(harness.fake.requestsOf("session.host_config.update"), 1);

      yield* ensureExistingThread(harness.runtime, thread);
      assert.lengthOf(harness.fake.requestsOf("session.host_config.get"), 1);
      assert.lengthOf(harness.fake.requestsOf("session.host_config.update"), 1);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("rebinds a rotated credential and drops what it no longer allows", () =>
    Effect.gen(function* () {
      yield* offerT3Mcp();
      const harness = yield* openHarness();
      yield* withHostConfig(harness);
      const thread = yield* ensureThread(harness.runtime);
      assert.lengthOf(harness.fake.requestsOf("session.mcp_temporary.attach"), 1);

      yield* offerT3Mcp({ capabilities: ["orchestration"], authorizationHeader: "Bearer rotated" });
      yield* ensureExistingThread(harness.runtime, thread);

      const attaches = harness.fake.requestsOf("session.mcp_temporary.attach");
      assert.lengthOf(attaches, 2);
      assert.deepEqual(attaches[1]!["servers"], {
        t3: {
          type: "http",
          url: "http://127.0.0.1:1234/mcp",
          headers: { Authorization: "Bearer rotated" },
        },
      });
      const instructions = String(harness.fake.hostConfigAppend);
      assert.include(instructions, "## T3 Code orchestration");
      assert.notInclude(instructions, "## T3 Code browser");
      assert.notInclude(instructions, "## T3 Code devices");
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("rebinds a rotated credential before a loaded session's next turn", () =>
    Effect.gen(function* () {
      yield* offerT3Mcp();
      const harness = yield* openHarness();
      yield* withHostConfig(harness);
      const thread = yield* ensureThread(harness.runtime);

      yield* offerT3Mcp({ capabilities: ["orchestration"], authorizationHeader: "Bearer rotated" });
      yield* harness.runtime.startTurn(turnInput(thread));

      const attaches = harness.fake.requestsOf("session.mcp_temporary.attach");
      assert.lengthOf(attaches, 2);
      assert.deepEqual(attaches[1]!["servers"], {
        t3: {
          type: "http",
          url: "http://127.0.0.1:1234/mcp",
          headers: { Authorization: "Bearer rotated" },
        },
      });
      const methods = harness.fake.requests.map((entry) => entry.method);
      assert.isBelow(
        methods.lastIndexOf("session.host_config.update"),
        methods.indexOf("session.submit"),
      );
      const instructions = String(harness.fake.hostConfigAppend);
      assert.include(instructions, "## T3 Code orchestration");
      assert.notInclude(instructions, "## T3 Code browser");
      assert.notInclude(instructions, "## T3 Code devices");
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );
});

describe("DimAdapter MCP mount adoption", () => {
  const adoptionTools = () => [
    {
      name: "t3_thread_list",
      source: "mcp",
      mcp: { serverId: `temporary:${dimMcpBindingId(THREAD_ID)}:t3`, toolName: "t3_thread_list" },
    },
  ];
  const adoptionFeatures = [
    "session.create",
    "session.submit",
    "session.fork",
    "session.mcp.identity",
    "session.host_config.update.instructions",
  ];
  const offerT3Mcp = Effect.gen(function* () {
    const mcp = yield* McpProviderSessions.McpProviderSessions;
    yield* mcp.set({
      environmentId: EnvironmentId.make("env-test"),
      threadId: THREAD_ID,
      providerSessionId: PROVIDER_SESSION_ID,
      providerInstanceId: INSTANCE_ID,
      endpoint: "http://127.0.0.1:1234/mcp",
      authorizationHeader: "Bearer test",
      browserToolsAvailable: true,
      capabilities: new Set(["orchestration", "preview", "device"]),
    });
  });

  it.effect("writes the tool sections only after the timeline lists the tools", () =>
    Effect.gen(function* () {
      yield* offerT3Mcp;
      const harness = yield* openHarness({ features: adoptionFeatures });
      const attached = yield* Deferred.make<void>();
      harness.fake.attachGate = attached;

      const pending = yield* Effect.forkChild(ensureThread(harness.runtime));
      yield* Deferred.await(attached);
      assert.lengthOf(harness.fake.requestsOf("session.host_config.update"), 0);

      harness.fake.pushEvent("context", "configured", { tools: adoptionTools() });
      const thread = yield* Fiber.join(pending);
      assert.strictEqual(thread.nativeThreadRef?.nativeId, SESSION_ID);
      const update = harness.fake.requestsOf("session.host_config.update")[0]!;
      const instructions = String(update["appendSystemPrompt"]);
      assert.include(instructions, "## T3 Code orchestration");
      assert.include(instructions, "## T3 Code browser");
      assert.include(instructions, "## T3 Code devices");
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("keeps the creation-time block when the timeline never confirms the mount", () =>
    Effect.gen(function* () {
      yield* offerT3Mcp;
      const harness = yield* openHarness({ features: adoptionFeatures });
      const pending = yield* Effect.forkChild(ensureThread(harness.runtime));
      yield* TestClock.adjust("5 seconds");
      const thread = yield* Fiber.join(pending);

      assert.lengthOf(harness.fake.requestsOf("session.host_config.update"), 0);
      const creation = String(harness.fake.requestsOf("session.create")[0]!["appendSystemPrompt"]);
      assert.notInclude(creation, "## T3 Code orchestration");

      // The tools are not in the timeline; a later turn waits no more for a mount that is silent.
      yield* harness.runtime.startTurn(turnInput(thread));
      assert.lengthOf(harness.fake.requestsOf("session.submit"), 1);
      assert.lengthOf(harness.fake.requestsOf("session.mcp_temporary.attach"), 1);
      assert.lengthOf(harness.fake.requestsOf("session.host_config.get"), 0);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("retries a failed mount before the next turn's message", () =>
    Effect.gen(function* () {
      yield* offerT3Mcp;
      const first = yield* openHarness({ features: adoptionFeatures });
      first.fake.adoptMcpOnAttach = true;
      yield* ensureThread(first.runtime);
      const full = first.fake.hostConfigAppend;
      assert.include(full, "## T3 Code orchestration");

      const second = yield* openHarness({
        features: adoptionFeatures,
        initialNativeThreadId: SESSION_ID,
        hostConfigAppend: full,
        hostConfigVersion: first.fake.hostConfigVersion,
      });
      second.fake.failMcpAttach = true;
      const thread = yield* ensureThread(second.runtime);
      assert.lengthOf(second.fake.requestsOf("session.mcp_temporary.attach"), 1);
      assert.notInclude(second.fake.hostConfigAppend, "## T3 Code orchestration");

      second.fake.failMcpAttach = false;
      second.fake.adoptMcpOnAttach = true;
      yield* second.runtime.startTurn(turnInput(thread));

      assert.lengthOf(second.fake.requestsOf("session.mcp_temporary.attach"), 2);
      const methods = second.fake.requests.map((entry) => entry.method);
      assert.isBelow(
        methods.lastIndexOf("session.host_config.update"),
        methods.indexOf("session.submit"),
      );
      const instructions = String(second.fake.hostConfigAppend);
      assert.include(instructions, "## T3 Code orchestration");
      assert.include(instructions, "## T3 Code browser");
      assert.include(instructions, "## T3 Code devices");
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("ignores another native branch's tool confirmation", () =>
    Effect.gen(function* () {
      yield* offerT3Mcp;
      const harness = yield* openHarness({ features: adoptionFeatures });
      const attached = yield* Deferred.make<void>();
      harness.fake.attachGate = attached;
      const pending = yield* Effect.forkChild(ensureThread(harness.runtime));
      yield* Deferred.await(attached);

      // Same session, binding, and tools, but a native branch: main is still waiting.
      harness.fake.pushSessionEvent(
        SESSION_ID,
        "context",
        "configured",
        { tools: adoptionTools() },
        null,
        "side",
      );
      yield* TestClock.adjust("4999 millis");
      assert.isUndefined(pending.pollUnsafe());
      assert.lengthOf(harness.fake.requestsOf("session.host_config.update"), 0);

      harness.fake.pushEvent("context", "configured", { tools: adoptionTools() });
      yield* Fiber.join(pending);
      const update = harness.fake.requestsOf("session.host_config.update")[0]!;
      assert.include(String(update["appendSystemPrompt"]), "## T3 Code orchestration");
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("waits once for a silent mount and recovers through the renew loop", () =>
    Effect.gen(function* () {
      yield* offerT3Mcp;
      const first = yield* openHarness({ features: adoptionFeatures });
      first.fake.adoptMcpOnAttach = true;
      yield* ensureThread(first.runtime);
      const full = first.fake.hostConfigAppend;
      assert.include(full, "## T3 Code orchestration");

      const second = yield* openHarness({
        features: adoptionFeatures,
        initialNativeThreadId: SESSION_ID,
        hostConfigAppend: full,
        hostConfigVersion: first.fake.hostConfigVersion,
      });
      second.fake.mcpAttachNever = true;
      const reopened = yield* Effect.forkChild(ensureThread(second.runtime));
      yield* TestClock.adjust("5 seconds");
      const thread = yield* Fiber.join(reopened);
      assert.lengthOf(second.fake.requestsOf("session.mcp_temporary.attach"), 1);
      assert.notInclude(second.fake.hostConfigAppend, "## T3 Code orchestration");

      // Later turns send no attach request and wait for nothing while the mount is silent.
      yield* second.runtime.startTurn(turnInput(thread));
      second.fake.pushEvent("input", "applied", { input_id: "input-1", mode: "queue" });
      second.fake.pushEvent("turn", "start", { turn_id: "silent-turn" });
      second.fake.pushEvent("turn", "end", {
        turn_id: "silent-turn",
        status: "completed",
        reason: "end_turn",
      });
      yield* second.waitFor(isTerminal);
      assert.lengthOf(second.fake.requestsOf("session.mcp_temporary.attach"), 1);
      assert.strictEqual(second.fake.requestsOf("session.host_config.get").length, 1);

      // The endpoint answers again; the existing renew loop rebinds without another message.
      second.fake.mcpAttachNever = false;
      second.fake.adoptMcpOnAttach = true;
      second.fake.mcpRenewMissing = 1;
      yield* TestClock.adjust("15 seconds");
      yield* TestClock.adjust("1500 millis");

      const recovered = yield* Effect.forkChild(
        second.runtime.startTurn({
          ...turnInput(thread),
          runId: RunId.make("run-2"),
          runOrdinal: 2,
          providerTurnOrdinal: 2,
          attemptId: RunAttemptId.make("attempt-2"),
          rootNodeId: NodeId.make("node-2"),
        }),
      );
      yield* TestClock.adjust("5 seconds");
      yield* Fiber.join(recovered);
      assert.lengthOf(second.fake.requestsOf("session.mcp_temporary.attach"), 2);
      const instructions = String(second.fake.hostConfigAppend);
      assert.include(instructions, "## T3 Code orchestration");
      assert.include(instructions, "## T3 Code browser");
      assert.include(instructions, "## T3 Code devices");
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("spends one five-second budget from attach to adoption", () =>
    Effect.gen(function* () {
      yield* offerT3Mcp;
      const first = yield* openHarness({ features: adoptionFeatures });
      first.fake.adoptMcpOnAttach = true;
      yield* ensureThread(first.runtime);
      const full = first.fake.hostConfigAppend;
      assert.include(full, "## T3 Code orchestration");

      const second = yield* openHarness({
        features: adoptionFeatures,
        initialNativeThreadId: SESSION_ID,
        hostConfigAppend: full,
        hostConfigVersion: first.fake.hostConfigVersion,
      });
      second.fake.mcpAttachDelay = "4 seconds";
      const pending = yield* Effect.forkChild(ensureThread(second.runtime));
      yield* TestClock.adjust("4 seconds");
      // The attach spent four of the five seconds; only one second of adoption wait is left.
      assert.isUndefined(pending.pollUnsafe());
      yield* TestClock.adjust("999 millis");
      assert.isUndefined(pending.pollUnsafe());
      yield* TestClock.adjust("1 millis");
      const thread = yield* Fiber.join(pending);
      assert.notInclude(second.fake.hostConfigAppend, "## T3 Code orchestration");

      // The exhausted budget is not spent again on the next turn.
      yield* second.runtime.startTurn(turnInput(thread));
      assert.lengthOf(second.fake.requestsOf("session.mcp_temporary.attach"), 1);
      assert.lengthOf(second.fake.requestsOf("session.submit"), 1);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );
});

describe("DimAdapter instruction ownership", () => {
  it("accepts only T3's text with an intact trailing stamp", () => {
    const baseline = dimSessionInstructions({
      runtimePolicy: runtimePolicy("full-access"),
      agentFeedback: "off",
      mcp: undefined,
    });
    assert.isDefined(dimInstructionsWrittenByT3(baseline));
    assert.isUndefined(dimInstructionsWrittenByT3(`${baseline}\n\nKeep the answer short.`));
    assert.isUndefined(dimInstructionsWrittenByT3(`${baseline}\n`));
    assert.isUndefined(
      dimInstructionsWrittenByT3(baseline.replace("through the Dim harness", "through Dim")),
    );
    assert.isUndefined(dimInstructionsWrittenByT3("Keep the answer short."));
    assert.isUndefined(dimInstructionsWrittenByT3(""));
  });
});

describe("DimAdapter T3 MCP binding", () => {
  const offerT3Mcp = Effect.gen(function* () {
    const mcp = yield* McpProviderSessions.McpProviderSessions;
    yield* mcp.set({
      environmentId: EnvironmentId.make("env-test"),
      threadId: THREAD_ID,
      providerSessionId: PROVIDER_SESSION_ID,
      providerInstanceId: INSTANCE_ID,
      endpoint: "http://127.0.0.1:1234/mcp",
      authorizationHeader: "Bearer test",
      browserToolsAvailable: false,
    });
  });
  const mcpCalls = (fake: FakeDim) =>
    fake.requests
      .filter((entry) => entry.method.startsWith("session.mcp_temporary."))
      .map((entry) => [
        entry.method.slice("session.mcp_temporary.".length),
        entry.params["sessionId"],
        entry.params["bindingId"],
      ]);

  it("derives one binding id per thread", () => {
    const id = dimMcpBindingId("thread-a");
    assert.strictEqual(dimMcpBindingId("thread-a"), id);
    assert.notStrictEqual(dimMcpBindingId("thread-b"), id);
    assert.match(id, /^[0-9a-f]{8}-[0-9a-f]{4}-8[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
  });

  it.effect("binds a thread's next T3 session under the same id", () =>
    Effect.gen(function* () {
      yield* offerT3Mcp;
      const first = yield* Effect.scoped(
        Effect.gen(function* () {
          const harness = yield* openHarness();
          yield* ensureThread(harness.runtime);
          return harness.fake;
        }),
      );
      const second = yield* openHarness({ initialNativeThreadId: SESSION_ID });
      yield* ensureThread(second.runtime);
      const id = dimMcpBindingId(THREAD_ID);
      assert.deepEqual(mcpCalls(first), [
        ["attach", SESSION_ID, id],
        ["detach", SESSION_ID, id],
      ]);
      assert.deepEqual(mcpCalls(second.fake), [["attach", SESSION_ID, id]]);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("binds again when Dim reports the binding missing", () =>
    Effect.gen(function* () {
      yield* offerT3Mcp;
      const harness = yield* openHarness();
      yield* ensureThread(harness.runtime);
      yield* TestClock.adjust("15 seconds");
      assert.strictEqual(harness.fake.requestsOf("session.mcp_temporary.attach").length, 1);
      harness.fake.mcpRenewMissing = 1;
      yield* TestClock.adjust("15 seconds");
      const attaches = harness.fake.requestsOf("session.mcp_temporary.attach");
      assert.strictEqual(attaches.length, 2);
      assert.strictEqual(attaches[1]!["bindingId"], dimMcpBindingId(THREAD_ID));
      yield* TestClock.adjust("15 seconds");
      assert.strictEqual(harness.fake.requestsOf("session.mcp_temporary.renew").length, 3);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("replaces a binding Dim holds with another configuration", () =>
    Effect.gen(function* () {
      yield* offerT3Mcp;
      const harness = yield* openHarness();
      harness.fake.mcpAttachConflicts = 1;
      yield* ensureThread(harness.runtime);
      const id = dimMcpBindingId(THREAD_ID);
      assert.deepEqual(mcpCalls(harness.fake), [
        ["attach", SESSION_ID, id],
        ["detach", SESSION_ID, id],
        ["attach", SESSION_ID, id],
      ]);
      yield* TestClock.adjust("15 seconds");
      assert.strictEqual(harness.fake.requestsOf("session.mcp_temporary.renew").length, 1);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );
});

describe("DimAdapter fork", () => {
  it.effect("reads rollback support before the first session opens", () =>
    Effect.gen(function* () {
      const fake = yield* makeFakeDim;
      fake.features = ["session.create", "session.submit"];
      const adapter = yield* makeDimAdapter({
        instanceId: INSTANCE_ID,
        connections: { connect: () => Effect.succeed(fake.connection) },
        probeHello: () => Effect.succeed(fake.connection.hello),
      });
      const capabilities = yield* adapter.getCapabilities();
      assert.strictEqual(capabilities.threads.canRollbackThread, false);
      assert.strictEqual(capabilities.checkpointing.providerCanRollbackConversation, false);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("keeps rollback when a forking daemon is probed before the first session", () =>
    Effect.gen(function* () {
      const fake = yield* makeFakeDim;
      fake.features = ["session.create", "session.submit", "session.fork"];
      const adapter = yield* makeDimAdapter({
        instanceId: INSTANCE_ID,
        connections: { connect: () => Effect.succeed(fake.connection) },
        probeHello: () => Effect.succeed(fake.connection.hello),
      });
      const capabilities = yield* adapter.getCapabilities();
      assert.strictEqual(capabilities.threads.canRollbackThread, true);
      assert.strictEqual(capabilities.checkpointing.providerCanRollbackConversation, true);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("keeps the previous claim when the handshake is not known", () =>
    Effect.gen(function* () {
      const fake = yield* makeFakeDim;
      fake.features = ["session.create", "session.submit"];
      const adapter = yield* makeDimAdapter({
        instanceId: INSTANCE_ID,
        connections: { connect: () => Effect.succeed(fake.connection) },
        probeHello: () => Effect.fail(new DimDaemonError({ detail: "daemon offline" })),
      });
      const capabilities = yield* adapter.getCapabilities();
      assert.strictEqual(capabilities.threads.canRollbackThread, true);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("refuses rollback when the daemon cannot fork", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness({ features: ["session.create", "session.submit"] });
      const thread = yield* ensureThread(harness.runtime);
      const capabilities = yield* harness.adapter.getCapabilities();
      assert.strictEqual(capabilities.threads.canRollbackThread, false);
      assert.strictEqual(capabilities.checkpointing.providerCanRollbackConversation, false);

      const result = yield* harness.runtime
        .rollbackThread({
          providerThread: thread,
          target: {
            type: "provider_turn",
            checkpointId: CheckpointId.make("checkpoint-1"),
            appRunOrdinal: 1,
            providerTurn: providerTurnStub(thread.id, "turn-a"),
          },
          providerThreadTurns: [],
        })
        .pipe(Effect.result);

      assert.strictEqual(result._tag, "Failure");
      assert.lengthOf(harness.fake.requestsOf("session.fork"), 0);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("forks at the selected turn's turn/end sequence", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const thread = yield* ensureThread(harness.runtime);
      const mcp = yield* McpProviderSessions.McpProviderSessions;
      yield* mcp.set({
        environmentId: EnvironmentId.make("env-test"),
        threadId: ThreadId.make("thread-forked"),
        providerSessionId: PROVIDER_SESSION_ID,
        providerInstanceId: INSTANCE_ID,
        endpoint: "http://127.0.0.1:1234/mcp",
        authorizationHeader: "Bearer test",
        browserToolsAvailable: false,
      });
      harness.fake.historyEvents = [
        {
          id: "e2",
          sequence: 2,
          create_at: 2,
          type: "turn",
          name: "start",
          data: { turn_id: "turn-a" },
        },
        {
          id: "e8",
          sequence: 8,
          create_at: 8,
          type: "turn",
          name: "end",
          data: { turn_id: "turn-a", status: "completed", reason: "end_turn" },
        },
        {
          id: "e18",
          sequence: 18,
          create_at: 18,
          type: "turn",
          name: "end",
          data: { turn_id: "turn-b", status: "completed", reason: "end_turn" },
        },
      ];
      const sourceTurn = providerTurnStub(thread.id, "turn-a");
      const forked = yield* harness.runtime.forkThread({
        sourceProviderThread: thread,
        sourceProviderTurns: [sourceTurn],
        providerTurnId: sourceTurn.id,
        targetThreadId: ThreadId.make("thread-forked"),
      });
      assert.deepEqual(harness.fake.requestsOf("session.fork"), [{ sessionId: SESSION_ID, at: 8 }]);
      assert.strictEqual(forked.nativeThreadRef?.nativeId, harness.fake.forkSessionId);
      assert.strictEqual(forked.appThreadId, ThreadId.make("thread-forked"));
      assert.deepEqual(forked.forkedFrom, {
        providerThreadId: thread.id,
        providerTurnId: sourceTurn.id,
      });
      assert.isTrue(
        harness.fake
          .requestsOf("session.attach")
          .some((params) => params["sessionId"] === harness.fake.forkSessionId),
      );
      assert.isTrue(
        harness.fake
          .requestsOf("session.mcp_temporary.attach")
          .some((params) => params["sessionId"] === harness.fake.forkSessionId),
      );
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("detaches a source session the runtime only borrowed for the fork", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      harness.fake.historyEvents = [
        {
          id: "e2",
          sequence: 2,
          create_at: 2,
          type: "turn",
          name: "end",
          data: { turn_id: "turn-a", status: "completed", reason: "end_turn" },
        },
      ];
      const source = attachedThread("dim-source");
      yield* harness.runtime.forkThread({
        sourceProviderThread: source,
        targetThreadId: ThreadId.make("thread-forked"),
      });
      assert.deepEqual(harness.fake.requestsOf("session.attach"), [
        { sessionId: "dim-source" },
        { sessionId: harness.fake.forkSessionId },
      ]);
      assert.deepEqual(harness.fake.requestsOf("session.detach"), [{ sessionId: "dim-source" }]);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("forks at the newest turn/end when no turn is selected", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const thread = yield* ensureThread(harness.runtime);
      harness.fake.historyEvents = [
        {
          id: "e18",
          sequence: 18,
          create_at: 18,
          type: "turn",
          name: "end",
          data: { turn_id: "turn-b", status: "completed", reason: "end_turn" },
        },
      ];
      yield* harness.runtime.forkThread({
        sourceProviderThread: thread,
        targetThreadId: ThreadId.make("thread-forked"),
      });
      assert.deepEqual(harness.fake.requestsOf("session.fork"), [
        { sessionId: SESSION_ID, at: 18 },
      ]);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("matches the forked session's instructions to the target thread", () =>
    Effect.gen(function* () {
      const mcp = yield* McpProviderSessions.McpProviderSessions;
      const config = {
        environmentId: EnvironmentId.make("env-test"),
        providerSessionId: PROVIDER_SESSION_ID,
        providerInstanceId: INSTANCE_ID,
        endpoint: "http://127.0.0.1:1234/mcp",
        authorizationHeader: "Bearer test",
        browserToolsAvailable: true,
      };
      yield* mcp.set({
        ...config,
        threadId: THREAD_ID,
        capabilities: new Set(["orchestration", "preview", "device"]),
      });
      const harness = yield* openHarness();
      harness.fake.features.push("session.host_config.update.instructions");
      const thread = yield* ensureThread(harness.runtime);
      const full = harness.fake.hostConfigAppend;
      assert.include(full, "## T3 Code browser");

      yield* mcp.set({
        ...config,
        threadId: ThreadId.make("thread-forked"),
        capabilities: new Set(["orchestration"]),
      });
      harness.fake.historyEvents = [
        {
          id: "e18",
          sequence: 18,
          create_at: 18,
          type: "turn",
          name: "end",
          data: { turn_id: "turn-b", status: "completed", reason: "end_turn" },
        },
      ];
      yield* harness.runtime.forkThread({
        sourceProviderThread: thread,
        targetThreadId: ThreadId.make("thread-forked"),
        runtimePolicy: runtimePolicy("full-access"),
      });

      const update = harness.fake.requestsOf("session.host_config.update")[1]!;
      assert.strictEqual(update["sessionId"], harness.fake.forkSessionId);
      const instructions = String(update["appendSystemPrompt"]);
      assert.include(instructions, "## T3 Code orchestration");
      assert.notInclude(instructions, "## T3 Code browser");
      assert.notInclude(instructions, "## T3 Code devices");
      assert.strictEqual(update["previousAppendSystemPrompt"], full);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );
});

describe("DimAdapter rollback", () => {
  const turnEndEvent = (sequence: number, turnId: string) => ({
    id: `event-${sequence}`,
    sequence,
    create_at: sequence,
    type: "turn",
    name: "end",
    data: { turn_id: turnId, status: "completed", reason: "end_turn" },
  });

  const rollbackToTurn = (
    thread: OrchestrationV2ProviderThread,
    nativeTurnId: string,
  ): ProviderAdapter.ProviderAdapterRollbackThreadInput => {
    const target = providerTurnStub(thread.id, nativeTurnId);
    return {
      providerThread: thread,
      target: {
        type: "provider_turn",
        checkpointId: CheckpointId.make("checkpoint-1"),
        appRunOrdinal: 1,
        providerTurn: target,
      },
      providerThreadTurns: [target],
    };
  };

  it.effect("forks the target turn and moves the thread to the fork", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const thread = yield* ensureThread(harness.runtime);
      yield* harness.runtime.applyThreadTitle!({ providerThread: thread, title: "Kept title" });
      harness.fake.historyEvents = [
        {
          id: "e2",
          sequence: 2,
          create_at: 2,
          type: "input",
          name: "message",
          data: {
            submission_id: "submission-1",
            user: { content: [{ type: "text", text: "first" }] },
          },
        },
        {
          id: "e5",
          sequence: 5,
          create_at: 5,
          type: "turn",
          name: "start",
          data: { turn_id: "turn-a" },
        },
        turnEndEvent(8, "turn-a"),
        turnEndEvent(18, "turn-b"),
      ];
      const snapshot = yield* harness.runtime.rollbackThread(rollbackToTurn(thread, "turn-a"));

      assert.deepEqual(harness.fake.requestsOf("session.fork"), [{ sessionId: SESSION_ID, at: 8 }]);
      assert.strictEqual(
        snapshot.providerThread.nativeThreadRef?.nativeId,
        harness.fake.forkSessionId,
      );
      assert.strictEqual(snapshot.providerThread.nativeConversationHeadRef?.nativeId, "turn-a");
      assert.strictEqual(snapshot.providerThread.status, "idle");
      assert.strictEqual(snapshot.providerThread.lastRunOrdinal, 1);
      assert.deepEqual(
        snapshot.messages.map((message) => ({ role: message.role, text: message.text })),
        [{ role: "user", text: "first" }],
      );
      assert.deepEqual(harness.fake.requestsOf("session.rename"), [
        { sessionId: SESSION_ID, title: "Kept title" },
        { sessionId: harness.fake.forkSessionId, title: "Kept title" },
      ]);
      assert.deepEqual(harness.fake.requestsOf("session.detach"), [{ sessionId: SESSION_ID }]);

      // The next turn runs on the fork, not on the source session.
      yield* harness.runtime.startTurn(turnInput(snapshot.providerThread));
      assert.strictEqual(
        harness.fake.requestsOf("session.submit").at(-1)?.["sessionId"],
        harness.fake.forkSessionId,
      );
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("attaches the source session when this runtime has not hosted it yet", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness({ initialNativeThreadId: SESSION_ID });
      harness.fake.attachTitle = "Restored title";
      harness.fake.historyEvents = [turnEndEvent(8, "turn-a")];
      const thread = attachedThread(SESSION_ID);
      const snapshot = yield* harness.runtime.rollbackThread(rollbackToTurn(thread, "turn-a"));

      assert.deepEqual(harness.fake.requestsOf("session.attach"), [
        { sessionId: SESSION_ID },
        { sessionId: harness.fake.forkSessionId },
      ]);
      assert.deepEqual(harness.fake.requestsOf("session.rename"), [
        { sessionId: harness.fake.forkSessionId, title: "Restored title" },
      ]);
      assert.deepEqual(harness.fake.requestsOf("session.detach"), [{ sessionId: SESSION_ID }]);
      assert.strictEqual(
        snapshot.providerThread.nativeThreadRef?.nativeId,
        harness.fake.forkSessionId,
      );
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("rolls back to thread start by forking at zero with no kept history", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const thread = yield* ensureThread(harness.runtime);
      harness.fake.historyEvents = [turnEndEvent(8, "turn-a")];
      const snapshot = yield* harness.runtime.rollbackThread({
        providerThread: thread,
        target: {
          type: "thread_start",
          checkpointId: CheckpointId.make("checkpoint-0"),
          appRunOrdinal: 0,
        },
        providerThreadTurns: [],
      });

      assert.deepEqual(harness.fake.requestsOf("session.fork"), [{ sessionId: SESSION_ID, at: 0 }]);
      assert.deepEqual(snapshot.messages, []);
      assert.isNull(snapshot.providerThread.nativeConversationHeadRef);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("restores T3's sections when rolling back to the thread start", () =>
    Effect.gen(function* () {
      const mcp = yield* McpProviderSessions.McpProviderSessions;
      yield* mcp.set({
        environmentId: EnvironmentId.make("env-test"),
        threadId: THREAD_ID,
        providerSessionId: PROVIDER_SESSION_ID,
        providerInstanceId: INSTANCE_ID,
        endpoint: "http://127.0.0.1:1234/mcp",
        authorizationHeader: "Bearer test",
        browserToolsAvailable: true,
        capabilities: new Set(["orchestration", "preview", "device"]),
      });
      const harness = yield* openHarness();
      harness.fake.features.push("session.host_config.update.instructions");
      const thread = yield* ensureThread(harness.runtime);
      const baseline = String(harness.fake.requestsOf("session.create")[0]!["appendSystemPrompt"]);
      // A fork at 0 comes back holding the creation-time block.
      harness.fake.hostConfigAppend = baseline;
      harness.fake.hostConfigVersion = 0;
      harness.fake.historyEvents = [turnEndEvent(8, "turn-a")];
      yield* harness.runtime.rollbackThread({
        providerThread: thread,
        target: {
          type: "thread_start",
          checkpointId: CheckpointId.make("checkpoint-0"),
          appRunOrdinal: 0,
        },
        providerThreadTurns: [],
      });

      const update = harness.fake.requestsOf("session.host_config.update")[1]!;
      assert.strictEqual(update["sessionId"], harness.fake.forkSessionId);
      assert.strictEqual(update["previousAppendSystemPrompt"], baseline);
      const instructions = String(update["appendSystemPrompt"]);
      assert.include(instructions, "## T3 Code browser");
      assert.include(instructions, "## T3 Code devices");
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("refuses to roll back while a turn is active", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const thread = yield* ensureThread(harness.runtime);
      yield* harness.runtime.startTurn(turnInput(thread));
      const failed = yield* harness.runtime
        .rollbackThread(rollbackToTurn(thread, "turn-a"))
        .pipe(Effect.flip);
      assert.strictEqual(failed._tag, "ProviderAdapterProtocolError");
      assert.strictEqual(harness.fake.requestsOf("session.fork").length, 0);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("refuses to roll back while Dim background work is running", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const thread = yield* ensureThread(harness.runtime);
      harness.fake.pushEvent("exec", "started", { task_id: "task-1", title: "sleep" });
      yield* harness.waitFor(
        (event) =>
          event.type === "provider_thread.updated" &&
          (event.providerThread.pendingBackgroundTasks?.length ?? 0) > 0,
      );
      const failed = yield* harness.runtime
        .rollbackThread(rollbackToTurn(thread, "turn-a"))
        .pipe(Effect.flip);
      assert.strictEqual(failed._tag, "ProviderAdapterProtocolError");
      assert.strictEqual(harness.fake.requestsOf("session.fork").length, 0);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("refuses to roll back a session Dim is still running", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness({ initialNativeThreadId: SESSION_ID });
      harness.fake.attachedRunning = true;
      harness.fake.historyEvents = [turnEndEvent(8, "turn-a")];
      const thread = attachedThread(SESSION_ID);
      const failed = yield* harness.runtime
        .rollbackThread(rollbackToTurn(thread, "turn-a"))
        .pipe(Effect.flip);
      assert.strictEqual(failed._tag, "ProviderAdapterProtocolError");
      assert.strictEqual(harness.fake.requestsOf("session.fork").length, 0);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );
});

describe("DimAdapter compaction", () => {
  it.effect("maps a completed compaction to a completed turn", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const thread = yield* ensureThread(harness.runtime);
      yield* harness.runtime.compactThread!(turnInput(thread));
      yield* harness.waitFor(isTerminal);
      const seen = yield* Ref.get(harness.events);
      const terminal = seen.find(isTerminal);
      assert.strictEqual(
        terminal?.type === "turn.terminal" ? terminal.status : undefined,
        "completed",
      );
      assert.isTrue(
        seen.some(
          (event) =>
            event.type === "turn_item.updated" &&
            event.turnItem.type === "compaction" &&
            event.turnItem.status === "completed",
        ),
      );
      assert.deepEqual(harness.fake.requestsOf("session.context.compact"), [
        { sessionId: SESSION_ID, branchId: "main" },
      ]);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("maps a failed compaction to a failed turn", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const thread = yield* ensureThread(harness.runtime);
      harness.fake.compactMode = "failed";
      yield* harness.runtime.compactThread!(turnInput(thread));
      yield* harness.waitFor(isTerminal);
      const seen = yield* Ref.get(harness.events);
      const terminal = seen.find(isTerminal);
      assert.strictEqual(
        terminal?.type === "turn.terminal" ? terminal.status : undefined,
        "failed",
      );
      assert.strictEqual(
        terminal?.type === "turn.terminal" ? terminal.failure?.message : undefined,
        "Compacted context does not reduce input.",
      );
      assert.isTrue(
        seen.some(
          (event) =>
            event.type === "turn_item.updated" &&
            event.turnItem.type === "compaction" &&
            event.turnItem.status === "failed",
        ),
      );
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("probes session methods lazily and caches the result", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const thread = yield* ensureThread(harness.runtime);
      assert.strictEqual(harness.fake.requestsOf("session.methods").length, 0);
      yield* harness.runtime.compactThread!(turnInput(thread));
      yield* harness.waitFor(isTerminal);
      assert.deepEqual(harness.fake.requestsOf("session.methods"), [{ sessionId: SESSION_ID }]);
      yield* harness.runtime.compactThread!(turnInput(thread));
      yield* harness.waitFor(isTerminal);
      assert.strictEqual(harness.fake.requestsOf("session.methods").length, 1);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("reports unsupported when the method is absent", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      harness.fake.methods = ["session.context.usage"];
      const thread = yield* ensureThread(harness.runtime);
      const failed = yield* harness.runtime.compactThread!(turnInput(thread)).pipe(Effect.flip);
      assert.strictEqual(failed._tag, "ProviderAdapterProtocolError");
      assert.strictEqual(harness.fake.requestsOf("session.context.compact").length, 0);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );
});

describe("DimAdapter skill mentions", () => {
  const submittedText = (harness: { readonly fake: FakeDim }, index = 0): unknown => {
    const submit = harness.fake.requestsOf("session.submit")[index]!;
    const content = (submit["user"] as { content: ReadonlyArray<Record<string, unknown>> }).content;
    return content[0]?.["text"];
  };

  it.effect("rewrites a listed Skill's mention and keeps other $words", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const thread = yield* ensureThread(harness.runtime);
      yield* harness.runtime.startTurn(
        turnInput(thread, { text: "$dimfixture and $HOME and $operatoronly" }),
      );
      assert.deepEqual(harness.fake.requestsOf("session.skills"), [
        { sessionId: SESSION_ID, branchId: "main" },
      ]);
      // `$HOME` is no Skill, and an operator-only Skill's token would not load either.
      assert.strictEqual(submittedText(harness), "/skill:dimfixture and $HOME and $operatoronly");
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("reads the catalog again so a Skill enabled mid-turn resolves", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const thread = yield* ensureThread(harness.runtime);
      yield* harness.runtime.startTurn(turnInput(thread, { text: "$dimfixture first" }));
      const started = yield* harness.waitFor((event) => event.type === "provider_turn.updated");
      const providerTurnId =
        started.type === "provider_turn.updated" ? started.providerTurn.id : undefined;
      harness.fake.pushEvent("input", "applied", { input_id: "input-1", mode: "queue" });
      harness.fake.pushEvent("turn", "start", { turn_id: "turn-1" });
      // The catalog changed after the turn started: the steer must see the new Skill.
      harness.fake.skills = [...harness.fake.skills, { name: "enabledlater", userInvocable: true }];
      yield* harness.runtime.steerTurn({
        threadId: THREAD_ID,
        runId: RunId.make("run-1"),
        providerThread: thread,
        providerTurnId: providerTurnId!,
        message: {
          messageId: MessageId.make("message-steer"),
          text: "$enabledlater again",
          attachments: [],
          createdBy: "user",
          creationSource: "server",
        },
      });
      assert.lengthOf(harness.fake.requestsOf("session.skills"), 2);
      assert.strictEqual(submittedText(harness, 1), "/skill:enabledlater again");
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("rewrites nothing when the catalog cannot be read", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const thread = yield* ensureThread(harness.runtime);
      harness.fake.failSkills = true;
      yield* harness.runtime.startTurn(turnInput(thread, { text: "$dimfixture please" }));
      assert.strictEqual(submittedText(harness), "$dimfixture please");
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("skips the catalog when the message carries no mention", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const thread = yield* ensureThread(harness.runtime);
      yield* harness.runtime.startTurn(turnInput(thread, { text: "hello" }));
      assert.lengthOf(harness.fake.requestsOf("session.skills"), 0);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );
});

describe("DimAdapter turn content", () => {
  it.effect("submits supported images as native blocks", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const thread = yield* ensureThread(harness.runtime);
      yield* writeAttachment("image-1", [137, 80, 78, 71]);
      yield* harness.runtime.startTurn(
        turnInput(thread, {
          text: "this screenshot",
          attachments: [imageAttachment("image-1")],
        }),
      );
      const submit = harness.fake.requestsOf("session.submit")[0]!;
      const content = (submit["user"] as { content: ReadonlyArray<Record<string, unknown>> })
        .content;
      assert.strictEqual(content[0]?.["type"], "text");
      const text = content[0]?.["text"];
      assert.isTrue(
        typeof text === "string" &&
          text.startsWith('this screenshot\n\n[Attached image "image-1.png" is saved at: '),
      );
      assert.deepEqual(content[1], {
        type: "image",
        source: { type: "base64", mediaType: "image/png", data: "iVBORw==" },
      });
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("sends a steer's image as a native block too", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const thread = yield* ensureThread(harness.runtime);
      yield* writeAttachment("image-2", [137, 80, 78, 71]);
      yield* harness.runtime.startTurn(turnInput(thread));
      const started = yield* harness.waitFor((event) => event.type === "provider_turn.updated");
      const providerTurnId =
        started.type === "provider_turn.updated" ? started.providerTurn.id : undefined;
      harness.fake.pushEvent("input", "applied", { input_id: "input-1", mode: "queue" });
      harness.fake.pushEvent("turn", "start", { turn_id: "turn-1" });
      yield* harness.runtime.steerTurn({
        threadId: THREAD_ID,
        runId: RunId.make("run-1"),
        providerThread: thread,
        providerTurnId: providerTurnId!,
        message: {
          messageId: MessageId.make("message-steer"),
          text: "again please",
          attachments: [imageAttachment("image-2")],
          createdBy: "user",
          creationSource: "server",
        },
      });
      const steerSubmit = harness.fake.requestsOf("session.submit")[1]!;
      assert.strictEqual(steerSubmit["mode"], "steer");
      const content = (steerSubmit["user"] as { content: ReadonlyArray<Record<string, unknown>> })
        .content;
      const steerText = content[0]?.["text"];
      assert.isTrue(
        typeof steerText === "string" &&
          steerText.startsWith('again please\n\n[Attached image "image-2.png" is saved at: '),
      );
      assert.match(String(steerText), /\[Attached image "image-2\.png" is saved at: .*image-2\]/u);
      assert.deepEqual(content[1], {
        type: "image",
        source: { type: "base64", mediaType: "image/png", data: "iVBORw==" },
      });
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );
});

describe("DimAdapter tool items", () => {
  const toolItem = (event: Event, nativeId: string) =>
    event.type === "turn_item.updated" && event.turnItem.nativeItemRef?.nativeId === nativeId
      ? event.turnItem
      : undefined;

  it.effect("presents MCP calls by their identity and searches with their results", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const thread = yield* ensureThread(harness.runtime);
      yield* harness.runtime.startTurn(turnInput(thread));
      harness.fake.pushEvent("input", "applied", { input_id: "input-1", mode: "queue" });
      harness.fake.pushEvent("turn", "start", { turn_id: "turn-1" });
      harness.fake.pushEvent("step", "tool-use", {
        turn_id: "turn-1",
        request_id: "request-1",
        call: {
          id: "call-t3",
          name: "mcp_t3_delegate_task_h0123456789ab",
          input: { task: "x" },
          mcp: { serverId: "temporary:binding-1:t3", toolName: "delegate_task" },
        },
      });
      const t3 = toolItem(
        yield* harness.waitFor((event) => toolItem(event, "tool:call-t3") !== undefined),
        "tool:call-t3",
      );
      assert.deepInclude(t3, { type: "dynamic_tool", toolName: "t3-code.delegate_task" });

      harness.fake.pushEvent("step", "tool-use", {
        turn_id: "turn-1",
        request_id: "request-1",
        call: { id: "call-grep", name: "grep", input: { pattern: "foo", path: "src" } },
      });
      harness.fake.pushEvent("step", "tool-result", {
        turn_id: "turn-1",
        request_id: "request-1",
        results: [
          {
            call_id: "call-grep",
            result: {
              content: "Matched 1 records in 1 shown files. Not truncated.\n\nsrc/a.ts\n  3| foo()",
              isError: false,
              structuredContent: {
                outputMode: "content",
                matches: [{ file: "src/a.ts", line: 3, column: 1, content: "foo()" }],
              },
            },
          },
        ],
      });
      const grep = toolItem(
        yield* harness.waitFor(
          (event) => toolItem(event, "tool:call-grep")?.status === "completed",
        ),
        "tool:call-grep",
      );
      assert.deepInclude(grep, {
        type: "file_search",
        title: "Searched foo in src",
        pattern: "foo",
        results: [{ fileName: "src/a.ts", line: 3, preview: "foo()" }],
      });
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );
});

describe("DimAdapter Code Mode children", () => {
  const dynamicToolOutput = (event: Event): string | undefined => {
    if (event.type !== "turn_item.updated" || event.turnItem.type !== "dynamic_tool") {
      return undefined;
    }
    return typeof event.turnItem.output === "string" ? event.turnItem.output : undefined;
  };

  it.effect("folds child tool calls and results into the parent tool's output", () =>
    Effect.gen(function* () {
      const harness = yield* openHarness();
      const thread = yield* ensureThread(harness.runtime);
      yield* harness.runtime.startTurn(turnInput(thread));
      harness.fake.pushEvent("input", "applied", { input_id: "input-1", mode: "queue" });
      harness.fake.pushEvent("turn", "start", { turn_id: "turn-1" });
      harness.fake.pushEvent("step", "tool-use", {
        turn_id: "turn-1",
        call: { id: "call-parent", name: "codemode", input: { code: "return tools.read()" } },
      });
      const parent = yield* harness.waitFor(
        (event) =>
          event.type === "turn_item.updated" &&
          event.turnItem.type === "dynamic_tool" &&
          event.turnItem.status === "running",
      );
      assert.strictEqual(
        parent.type === "turn_item.updated" ? parent.turnItem.nativeItemRef?.nativeId : undefined,
        "tool:call-parent",
      );

      harness.fake.pushEvent(
        "step",
        "tool-call",
        {
          turn_id: "turn-1",
          request_id: "request-1",
          calls: [{ id: "child-1", name: "read", input: { path: "/tmp/a" } }],
        },
        "call-parent",
      );
      const withCall = yield* harness.waitFor(
        (event) => dynamicToolOutput(event)?.includes("→ read") ?? false,
      );
      assert.match(String(dynamicToolOutput(withCall)), /→ read \{"path":"\/tmp\/a"\}/u);

      harness.fake.pushEvent(
        "step",
        "tool-result",
        {
          turn_id: "turn-1",
          request_id: "request-1",
          results: [{ call_id: "child-1", result: { content: "hello", isError: false } }],
        },
        "call-parent",
      );
      const withResult = yield* harness.waitFor(
        (event) => dynamicToolOutput(event)?.includes("← read: hello") ?? false,
      );
      assert.match(
        String(dynamicToolOutput(withResult)),
        /→ read \{"path":"\/tmp\/a"\}\n← read: hello/u,
      );

      harness.fake.pushEvent("step", "tool-result", {
        turn_id: "turn-1",
        request_id: "request-1",
        results: [{ call_id: "call-parent", result: { content: "done", isError: false } }],
      });
      const completed = yield* harness.waitFor(
        (event) =>
          event.type === "turn_item.updated" &&
          event.turnItem.type === "dynamic_tool" &&
          event.turnItem.status === "completed",
      );
      assert.match(String(dynamicToolOutput(completed)), /← read: hello\ndone$/u);

      const seen = yield* Ref.get(harness.events);
      assert.isUndefined(
        seen.find(
          (event) =>
            event.type === "turn_item.updated" &&
            event.turnItem.nativeItemRef?.nativeId === "tool:child-1",
        ),
      );
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );
});
