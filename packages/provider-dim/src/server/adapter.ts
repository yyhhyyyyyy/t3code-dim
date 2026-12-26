import type { MessageId, RuntimeRequestId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ChatAttachment } from "@t3tools/contracts/chatAttachment";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type {
  OrchestrationV2ExecutionNode,
  OrchestrationV2ProviderCapabilities,
  OrchestrationV2ProviderFailure,
  OrchestrationV2ProviderSession,
  OrchestrationV2ProviderThread,
  OrchestrationV2ProviderTurn,
  OrchestrationV2RuntimeRequest,
  OrchestrationV2TurnItem,
  OrchestrationV2UserInputQuestion,
} from "@t3tools/contracts/orchestrationV2";
import { type ProviderInstanceId, ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import {
  type ProviderApprovalDecision,
  type ProviderUserInputAnswers,
  type RuntimeMode,
  isRuntimeModeAbove,
} from "@t3tools/contracts/providerPolicy";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";

import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import type * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import {
  isProviderNativeImageAttachment,
  providerMessageTextWithAttachmentPaths,
} from "@t3tools/provider-core/server/attachmentPrompt";
import { randomUuidV4 } from "@t3tools/provider-core/server/randomUuid";
import { turnScopedSelectionTransition } from "@t3tools/provider-core/server/selectionTransition";

import {
  buildDimThreadSnapshot,
  DIM_RESOURCE_ACCESS_TOOL,
  dimApprovalAppName,
  dimApprovalKind,
  dimApprovalOptions,
  dimApprovalPrompt,
  dimDelta,
  dimFileGrantTarget,
  dimResourceAccessPrompt,
  dimResourceGrantPath,
  dimSessionGrantWarning,
  dimModelOutputEnd,
  dimModelProgress,
  dimProviderFailure,
  dimAskUserQuestions,
  dimResourceAccess,
  dimToolCalls,
  dimFileSearchResults,
  dimMcpIdentity,
  dimMcpToolPresentation,
  dimSearchPreview,
  dimToolItemKind,
  dimToolTitle,
  dimRollbackCut,
  dimToolResults,
  dimLatestTurnEndSequence,
  dimToolUse,
  dimTurnEnd,
  dimTurnEndSequence,
  dimUserInput,
  type DimMcpIdentity,
  type DimResourceAccess,
} from "./events.ts";
import {
  DIM_BRANCH,
  isRecord,
  parseDimEvent,
  parseDimModelSlug,
  recordArray,
  recordField,
  recordNumber,
  recordString,
  dimEvent,
  dimState,
  type DimCreateResult,
  type DimHelloResult,
  type DimHistoryResult,
  type DimNotice,
  type DimSessionEvent,
} from "./protocol.ts";
import type { McpProviderSessionConfig } from "@t3tools/provider-core/server/mcpSession";
import type { DimDaemonError, DimDaemonFailure } from "./daemon.ts";
import { dimInstructionsWrittenByT3, dimSessionInstructions } from "./instructions.ts";
import { dimMcpBindingId } from "./mcpBinding.ts";
import { dimSkillMentionText, hasDimSkillMention } from "./prompts.ts";
import {
  DimRpcError,
  DimTransportError,
  type DimConnection,
  type DimConnectionError,
} from "./transport.ts";

export const DIM_PROVIDER: ProviderDriverKind = ProviderDriverKind.make("dim");

const DIM_CAPABILITIES: OrchestrationV2ProviderCapabilities = {
  runtimePolicy: { enforcement: "native" },
  sessions: {
    supportsMultipleProviderThreadsPerSession: false,
    supportsModelSwitchInSession: true,
    supportsProviderSwitchingViaHandoff: true,
    supportsRuntimeModeSwitchInSession: true,
    pendingRequestsSurviveRestart: false,
  },
  threads: {
    canCreateEmptyThread: true,
    canReadThreadSnapshot: true,
    canRollbackThread: true,
    canForkThread: true,
    canForkFromTurn: true,
    canForkFromSubagentThread: false,
    exposesNativeThreadId: true,
  },
  turns: {
    exposesNativeTurnId: true,
    emitsTurnStarted: true,
    emitsTurnCompleted: true,
    supportsInterrupt: true,
    supportsActiveSteering: true,
    supportsSteeringByInterruptRestart: false,
    supportsQueuedMessages: true,
    // A steer is one more session.submit, whose user content carries image blocks.
    activeSteeringAcceptsAttachments: true,
    terminalStatusQuality: "strong",
  },
  streaming: {
    streamsAssistantText: true,
    streamsReasoning: true,
    streamsToolOutput: false,
    streamsPlanText: false,
    emitsMessageCompleted: true,
  },
  tools: {
    exposesToolItemIds: true,
    emitsToolStarted: true,
    emitsToolCompleted: true,
    emitsToolOutput: false,
    supportsMcpTools: true,
    supportsDynamicToolCallbacks: false,
  },
  approvals: {
    supportsCommandApproval: true,
    supportsFileReadApproval: true,
    supportsFileChangeApproval: true,
    supportsApplyPatchApproval: false,
    approvalsHaveNativeRequestIds: true,
    approvalCallbacksAreLiveOnly: false,
    approvalsCanOriginateFromSubagents: false,
  },
  planning: {
    emitsPlanUpdated: false,
    emitsTodoList: false,
    emitsProposedPlan: false,
    supportsStructuredQuestions: true,
    planDeltasHaveItemIds: false,
  },
  subagents: {
    supportsSubagents: false,
    exposesSubagentThreadIds: false,
    emitsSubagentLifecycle: false,
    canWaitForSubagents: false,
    canCloseSubagents: false,
    canForkSubagentThread: false,
  },
  context: {
    acceptsSystemContext: false,
    acceptsDeveloperContext: false,
    acceptsSyntheticUserContext: true,
    canGenerateSummaries: false,
    canConsumeHandoffSummaries: true,
    supportsDeltaHandoff: true,
    supportsFullThreadHandoff: true,
    maxRecommendedHandoffChars: null,
  },
  checkpointing: {
    appCanCheckpointFilesystem: true,
    supportsNestedCheckpointScopes: false,
    providerCanRollbackConversation: true,
    providerRollbackReturnsSnapshot: true,
    providerCanReadConversationSnapshot: true,
  },
  identity: {
    nativeThreadIds: "strong",
    nativeTurnIds: "strong",
    nativeItemIds: "strong",
    nativeRequestIds: "strong",
  },
};

const isProviderAdapterProtocolError = Schema.is(ProviderAdapter.ProviderAdapterProtocolError);
const encodeJsonValue = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));

const isDimRpcError = Schema.is(DimRpcError);
const isDimTransportError = Schema.is(DimTransportError);
const isDimAppError = (error: unknown, appError: string) =>
  isDimRpcError(error) && error.appError === appError;
/** A request Dim never answered; unlike a refusal, it can still finish after the caller gave up. */
const isDimTimeout = (error: unknown) =>
  isDimTransportError(error) && error.detail.endsWith(" timed out");

const STREAM_FLUSH_MS = 50;
const DIM_MCP_LEASE_RENEW = "15 seconds";
/** Attaching and waiting for the timeline share this budget; nothing waits past it. */
const DIM_MCP_MOUNT_BUDGET = Duration.seconds(5);
const DIM_CONTEXT_USAGE_TIMEOUT = "2 seconds";
const DIM_CAPABILITY_PROBE_TIMEOUT = "2 seconds";
const DIM_INSTRUCTIONS_TIMEOUT = "1 second";
const DIM_STEER_TIMEOUT = "10 seconds";
const DIM_SKILLS_TIMEOUT = "3 seconds";
const DIM_APPROVAL_METHODS_TIMEOUT = "2 seconds";
const DIM_MAX_SEEN_EVENT_IDS = 2_048;
// The daemon refuses a frame above 16 MiB, and every base64 image rides in one submit frame.
const DIM_SUBMIT_IMAGE_BASE64_BUDGET = 12 * 1024 * 1024;
const DIM_MAX_CHILD_ACTIVITY_LINES = 50;
const DIM_MAX_CHILD_ACTIVITY_CHARS = 300;

export type DimConnectionFactoryError = DimConnectionError | DimDaemonError;

export interface DimConnectionFactory {
  readonly connect: (input: {
    readonly threadId: ThreadId;
    readonly clientName: string;
  }) => Effect.Effect<DimConnection, DimConnectionFactoryError, Scope.Scope>;
}

export interface DimAdapterOptions {
  readonly instanceId: ProviderInstanceId;
  readonly connections: DimConnectionFactory;
  readonly modelContextWindows?: Ref.Ref<ReadonlyMap<string, number>>;
  /** Reads the daemon handshake without starting a session. */
  readonly probeHello?: () => Effect.Effect<DimHelloResult, DimDaemonFailure>;
  /** Turns Dim starts with no T3 turn open, such as a finished background command's wake, become runs here. */
  readonly continuationRequests?: {
    readonly offer: (
      request: ProviderContinuationRequests.ProviderContinuationRequest,
    ) => Effect.Effect<void>;
  };
}

/** A turn Dim started on its own, held until T3 starts the run that shows it. */
interface DimWake {
  readonly sessionId: string;
  readonly events: DimSessionEvent[];
  /** Whether the last turn in `events` is still open in Dim. */
  running: boolean;
}

interface ToolItemState {
  readonly nativeItemId: string;
  readonly name: string;
  readonly startedAt: DateTime.Utc;
  input: Record<string, unknown>;
  /** The MCP server and tool behind the call, when Dim names them. */
  mcp?: DimMcpIdentity;
  status: "running" | "completed" | "failed" | "cancelled" | "interrupted";
  output?: string;
  structured?: unknown;
  taskId?: string;
  /** Code Mode children this call ran, folded into the row's output. */
  readonly childActivity: string[];
}

interface ActiveDimTurn {
  readonly turnInput: ProviderAdapter.ProviderAdapterTurnInput;
  providerTurn: OrchestrationV2ProviderTurn;
  dimTurnId: string | null;
  readonly startedAt: DateTime.Utc;
  readonly submissionId: string;
  inputEventId: string | null;
  startApplied: boolean;
  readonly compact: boolean;
  pendingStopReason: string | null;
  stopSent: boolean;
  readonly itemOrdinals: Map<string, number>;
  nextOrdinal: number;
  readonly textByRequest: Map<string, StreamState>;
  readonly thinkingByRequest: Map<string, StreamState>;
  /** The last live text/thinking each request reported before its `step/*` commit. */
  readonly progressByRequest: Map<string, DimProgressSnapshot>;
  readonly toolItems: Map<string, ToolItemState>;
  /** Child call id to tool name, so a child result can name the call it settles. */
  readonly childCallNames: Map<string, string>;
  readonly steers: Map<
    string,
    { messageId: MessageId; inputEventId: string | null; done: boolean }
  >;
  lastFailure: OrchestrationV2ProviderFailure | null;
}

interface DimProgressSnapshot {
  readonly text: string;
  readonly textOffset: number;
  readonly thinking: string;
  readonly thinkingOffset: number;
}

interface StreamState {
  text: string;
  readonly startedAt: DateTime.Utc;
  completed: boolean;
  flushScheduled: boolean;
  flushFiber: Fiber.Fiber<void, never> | null;
}

interface DimApprovalAnswer {
  readonly decision: "allow" | "deny";
  readonly grantScope: "session" | null;
}

interface PendingApproval {
  readonly nativeRequestId: string;
  readonly requestId: RuntimeRequestId;
  /** Set when Dim's `request_resource_access` asks for a grant that has no one-time form. */
  readonly resourceAccess: DimResourceAccess | null;
  /** A write grant the session's read-only preset would refuse anyway. */
  readonly resourceWriteBlocked: boolean;
  /** Whether Dim would bind a session grant to this approval's plain allow. */
  readonly sessionGrant: boolean;
  /** The answer already sent for this request; T3 retries resend it instead of widening. */
  answer: DimApprovalAnswer | null;
  /** Why Dim refused the session scope; retries explain that reason instead of guessing. */
  refusal: DimAnswerRefusal | null;
  runtimeRequest: OrchestrationV2RuntimeRequest;
  node: OrchestrationV2ExecutionNode;
  turnItem: OrchestrationV2TurnItem;
}

interface PendingQuestion {
  /** The batch's `request_id` from `step/tool-call`. */
  readonly dimRequestId: string;
  readonly callId: string;
  readonly requestId: RuntimeRequestId;
  readonly questions: ReadonlyArray<OrchestrationV2UserInputQuestion>;
  runtimeRequest: OrchestrationV2RuntimeRequest;
  node: OrchestrationV2ExecutionNode;
  turnItem: OrchestrationV2TurnItem;
}

interface ThreadState {
  readonly sessionId: string;
  readonly cwd: string;
  providerThread: OrchestrationV2ProviderThread;
}

const protocolError = (detail: string) =>
  new ProviderAdapter.ProviderAdapterProtocolError({ driver: DIM_PROVIDER, detail });

const DIM_DECIDE_SETTLED = /absent or already resolved|was cancelled|branch is closed/iu;
const DIM_DECIDE_CANCELLED = /was cancelled|branch is closed/iu;
const DIM_DECIDE_HUMAN_REQUIRED = /requires a direct human decision/iu;

interface DimAnswerRefusal {
  readonly reason: string;
  /** The daemon does not know `grantScope`; only then does this connection stop offering one. */
  readonly unsupported: boolean;
}

/** Why Dim refused an approval's `grantScope`, or null when the failure was about something else. */
function dimGrantScopeRefusal(error: DimRpcError): DimAnswerRefusal | null {
  if (error.appError !== "session_grants_failed" && error.code !== -32602) return null;
  if (DIM_DECIDE_SETTLED.test(error.detail) || DIM_DECIDE_HUMAN_REQUIRED.test(error.detail)) {
    return null;
  }
  // A daemon older than grant scopes decodes the unknown field and names nothing better.
  return error.detail === "Invalid request parameters"
    ? { reason: "this Dim version cannot save an approval grant", unsupported: true }
    : { reason: error.detail, unsupported: false };
}

/** Dim no longer holds the approval: another client answered it, or its turn was cancelled. */
function dimDecisionSettled(error: DimRpcError | DimTransportError): boolean {
  return isDimRpcError(error) && DIM_DECIDE_SETTLED.test(error.detail);
}

/** The turn was stopped before the answer landed; the request is definitively cancelled. */
function dimDecisionCancelled(error: DimRpcError | DimTransportError): boolean {
  return isDimRpcError(error) && DIM_DECIDE_CANCELLED.test(error.detail);
}

type DimPermissionPreset = "read-only" | "workspace-write" | "full-access";

function dimPreset(
  policy: Pick<ProviderAdapter.ProviderAdapterRuntimePolicy, "runtimeMode" | "maxRuntimeMode">,
): DimPermissionPreset {
  const ceiling = policy.maxRuntimeMode;
  const runtimeMode: RuntimeMode =
    ceiling && isRuntimeModeAbove(policy.runtimeMode, ceiling) ? ceiling : policy.runtimeMode;
  switch (runtimeMode) {
    case "approval-required":
      return "read-only";
    case "full-access":
      return "full-access";
    default:
      return "workspace-write";
  }
}

function dimSelection(selection: ModelSelection): {
  readonly model: { provider: string; modelId: string } | null;
  readonly effort: string | null;
} {
  const parsed = parseDimModelSlug(selection.model);
  const effort = selection.options?.find((option) => option.id === "effort")?.value;
  return {
    model: parsed === null ? null : { provider: parsed.providerId, modelId: parsed.modelId },
    effort: typeof effort === "string" && effort !== "default" ? effort : null,
  };
}

/** One line of Code Mode child activity, bounded so a busy program cannot flood the row. */
function dimChildActivityLine(line: string): string {
  return line.length <= DIM_MAX_CHILD_ACTIVITY_CHARS
    ? line
    : `${line.slice(0, DIM_MAX_CHILD_ACTIVITY_CHARS - 1)}…`;
}

const dimBase64Length = (bytes: number): number => Math.ceil(bytes / 3) * 4;

/** The `session.question.respond` answers, or null when a question has no answer Dim accepts. */
function dimQuestionAnswers(
  questions: ReadonlyArray<OrchestrationV2UserInputQuestion>,
  answers: ProviderUserInputAnswers,
): ReadonlyArray<{ questionId: string; selected: ReadonlyArray<string>; custom?: string }> | null {
  const mapped: Array<{
    questionId: string;
    selected: ReadonlyArray<string>;
    custom?: string;
  }> = [];
  for (const question of questions) {
    const raw = answers[question.id];
    const values =
      typeof raw === "string"
        ? [raw]
        : Array.isArray(raw)
          ? raw.filter((value): value is string => typeof value === "string")
          : [];
    if (values.length === 0) return null;
    const labels = new Set(question.options.map((option) => option.label));
    const selected: string[] = [];
    let custom: string | undefined;
    for (const value of values) {
      if (labels.has(value)) {
        if (!selected.includes(value)) selected.push(value);
      } else if (custom === undefined) {
        custom = value;
      } else {
        return null;
      }
    }
    if (question.multiSelect !== true && selected.length > 1) return null;
    if (selected.length > 0 && question.multiSelect !== true) custom = undefined;
    if (selected.length === 0 && custom === undefined) return null;
    if (custom !== undefined && (question.allowCustomAnswer === false || custom.trim() === "")) {
      return null;
    }
    mapped.push({ questionId: question.id, selected, ...(custom === undefined ? {} : { custom }) });
  }
  return mapped;
}

const decodeCreate = (
  value: unknown,
): Effect.Effect<DimCreateResult, ProviderAdapter.ProviderAdapterProtocolError> =>
  Effect.suspend(() => {
    const sessionId = recordString(value, "sessionId");
    return sessionId === undefined
      ? Effect.fail(protocolError("Dim session.create returned no sessionId"))
      : Effect.succeed(value as DimCreateResult);
  });

const decodeHistory = (
  value: unknown,
): Effect.Effect<DimHistoryResult, ProviderAdapter.ProviderAdapterProtocolError> =>
  Effect.suspend(() => {
    const record = isRecord(value) ? value : {};
    const events = recordArray(record, "events");
    if (events === undefined) {
      return Effect.fail(protocolError("Dim session.history returned no events"));
    }
    return Effect.succeed({
      events: events.flatMap((event) => {
        const parsed = parseDimEvent(event);
        return parsed === null ? [] : [parsed];
      }),
      through: typeof record["through"] === "number" ? record["through"] : 0,
      nextAfter: typeof record["nextAfter"] === "number" ? record["nextAfter"] : 0,
      done: record["done"] === true,
    });
  });

export const makeDimAdapter = Effect.fn("DimAdapter.make")(function* (options: DimAdapterOptions) {
  const idAllocator = yield* IdAllocator.IdAllocatorV2;
  const host = yield* ProviderHost.ProviderHost;
  const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
  const fileSystem = yield* FileSystem.FileSystem;
  const contextWindows: Ref.Ref<ReadonlyMap<string, number>> =
    options.modelContextWindows ?? (yield* Ref.make<ReadonlyMap<string, number>>(new Map()));
  // Before a hello, keep the previous claim: the snapshot stays false, and a daemon without
  // `session.fork` is refused once its hello arrives and again before any fork call.
  let supportsConversationRollback = true;
  let handshakeKnown = false;
  const readDaemonHandshake = Effect.gen(function* () {
    if (handshakeKnown) return;
    handshakeKnown = true;
    if (options.probeHello === undefined) return;
    const hello = yield* options.probeHello().pipe(
      Effect.timeoutOption(DIM_CAPABILITY_PROBE_TIMEOUT),
      Effect.orElseSucceed(() => Option.none()),
    );
    if (Option.isSome(hello)) {
      supportsConversationRollback = hello.value.features?.includes("session.fork") === true;
    }
  });
  const currentCapabilities = (): OrchestrationV2ProviderCapabilities =>
    supportsConversationRollback
      ? DIM_CAPABILITIES
      : {
          ...DIM_CAPABILITIES,
          threads: { ...DIM_CAPABILITIES.threads, canRollbackThread: false },
          checkpointing: {
            ...DIM_CAPABILITIES.checkpointing,
            providerCanRollbackConversation: false,
          },
        };

  return {
    instanceId: options.instanceId,
    driver: DIM_PROVIDER,
    getCapabilities: Effect.fn("DimAdapter.getCapabilities")(function* () {
      yield* readDaemonHandshake;
      return currentCapabilities();
    }),
    planSelectionTransition: Effect.fn("DimAdapter.planSelectionTransition")(function () {
      return Effect.succeed(turnScopedSelectionTransition());
    }),
    openSession: Effect.fn("DimAdapter.openSession")(function* (
      input: ProviderAdapter.ProviderAdapterOpenSessionInput,
    ) {
      const scope = yield* Effect.scope;
      const connection = yield* options.connections
        .connect({ threadId: input.threadId, clientName: "T3 Code" })
        .pipe(
          Effect.mapError(
            (cause) =>
              new ProviderAdapter.ProviderAdapterOpenSessionError({
                driver: DIM_PROVIDER,
                providerSessionId: input.providerSessionId,
                cause,
              }),
          ),
        );
      supportsConversationRollback = connection.hello.features?.includes("session.fork") === true;
      handshakeKnown = true;
      const events = yield* Queue.unbounded<
        ProviderAdapter.ProviderAdapterEvent,
        ProviderAdapter.ProviderAdapterError | Cause.Done
      >();
      const emit = (event: ProviderAdapter.ProviderAdapterEvent) =>
        Queue.offer(events, event).pipe(Effect.asVoid);
      const createdAt = yield* DateTime.now;
      let sessionEntity: OrchestrationV2ProviderSession = {
        id: input.providerSessionId,
        driver: DIM_PROVIDER,
        providerInstanceId: options.instanceId,
        status: "starting",
        cwd: input.runtimePolicy.cwd ?? host.paths.cwd,
        model: input.modelSelection.model,
        capabilities: currentCapabilities(),
        extensionStatuses: [],
        createdAt,
        updatedAt: createdAt,
        lastError: null,
      };
      let threadState: ThreadState | null = null;
      let activeTurn: ActiveDimTurn | null = null;
      let closed = false;
      let appliedModel: string | null = null;
      let defaultModel: { provider: string; modelId: string } | null = null;
      let appliedEffort: string | null = null;
      let appliedPreset: DimPermissionPreset | null = null;
      let appliedTitle: string | null = null;
      let sessionMethods: { sessionId: string; names: ReadonlySet<string> } | null = null;
      /** Set once Dim answers a grant-scoped allow with a refusal, so later cards stop offering it. */
      let grantScopeRefused = false;
      let mcpBindingId: string | null = null;
      let mcpAttachedFor: string | null = null;
      /** The credential the live binding was made with; a shared thread can get a new one. */
      let mcpAuthorizationHeader: string | null = null;
      /** The session's timeline is known to hold this binding's tools. */
      let mcpAdoptedFor: string | null = null;
      /** Attached, but no timeline event confirmed it; waiting again would slow every turn. */
      let mcpUnconfirmedFor: string | null = null;
      /** When this mount's budget started; a mount that spans turns cannot wait each turn. */
      let mcpMountStartedAt: number | null = null;
      let mcpAdoptionWait: {
        readonly sessionId: string;
        readonly bindingId: string;
        readonly adopted: Deferred.Deferred<void>;
      } | null = null;
      let mcpRenew: Fiber.Fiber<void, never> | null = null;
      /** What this connection last confirmed, or wrote, as the session's append prompt. */
      let instructionsKnown: { readonly sessionId: string; readonly text: string | null } | null =
        null;
      /** A sync whose outcome stayed unknown; a silent daemon is not paid again every turn. */
      let instructionsTried: { readonly sessionId: string; readonly wanted: string } | null = null;
      let lastRuntimePolicy = input.runtimePolicy;
      let pendingImport: string | null | undefined = input.initialNativeThreadId;
      const pendingApprovals = new Map<string, PendingApproval>();
      const pendingQuestions = new Map<string, PendingQuestion>();
      const backgroundTasks = new Map<
        string,
        { readonly description: string | null; readonly nativeItemId: string | null }
      >();
      const seenEventIds = new Set<string>();
      const seenOrder: string[] = [];
      let pendingWake: DimWake | null = null;
      // Replaying a wake into its run must not interleave with live events.
      const eventPermit = yield* Semaphore.make(1);

      const updateSession = Effect.fn("DimAdapter.updateSession")(function* (
        status: OrchestrationV2ProviderSession["status"],
        lastError: string | null = null,
      ) {
        const updatedAt = yield* DateTime.now;
        sessionEntity = { ...sessionEntity, status, lastError, updatedAt };
        yield* emit({
          type: "provider_session.updated",
          driver: DIM_PROVIDER,
          providerSession: sessionEntity,
        });
      });

      yield* updateSession("ready");

      const rememberEvent = (id: string): boolean => {
        if (seenEventIds.has(id)) return false;
        seenEventIds.add(id);
        seenOrder.push(id);
        if (seenOrder.length > DIM_MAX_SEEN_EVENT_IDS) {
          const oldest = seenOrder.shift();
          if (oldest !== undefined) seenEventIds.delete(oldest);
        }
        return true;
      };

      const itemOrdinal = (turn: ActiveDimTurn, nativeItemId: string): number => {
        const existing = turn.itemOrdinals.get(nativeItemId);
        if (existing !== undefined) return existing;
        const ordinal = turn.nextOrdinal++;
        turn.itemOrdinals.set(nativeItemId, ordinal);
        return ordinal;
      };

      const itemBase = (
        turn: ActiveDimTurn,
        nativeItemId: string,
        startedAt: DateTime.Utc,
        updatedAt: DateTime.Utc,
      ) => ({
        id: idAllocator.derive.turnItemFromProviderItem({
          driver: DIM_PROVIDER,
          nativeItemId,
        }),
        threadId: turn.turnInput.threadId,
        runId: turn.turnInput.runId,
        nodeId: idAllocator.derive.nodeFromProviderItem({ driver: DIM_PROVIDER, nativeItemId }),
        providerThreadId: turn.turnInput.providerThread.id,
        providerTurnId: turn.providerTurn.id,
        nativeItemRef: {
          driver: DIM_PROVIDER,
          nativeId: nativeItemId,
          strength: "strong" as const,
        },
        parentItemId: null,
        ordinal: itemOrdinal(turn, nativeItemId),
        startedAt,
        updatedAt,
      });

      const emitNode = (
        turn: ActiveDimTurn,
        nativeItemId: string,
        kind: OrchestrationV2ExecutionNode["kind"],
        status: OrchestrationV2ExecutionNode["status"],
        startedAt: DateTime.Utc,
        completedAt: DateTime.Utc | null,
      ) =>
        emit({
          type: "node.updated",
          driver: DIM_PROVIDER,
          node: {
            id: idAllocator.derive.nodeFromProviderItem({ driver: DIM_PROVIDER, nativeItemId }),
            threadId: turn.turnInput.threadId,
            runId: turn.turnInput.runId,
            parentNodeId: turn.turnInput.rootNodeId,
            rootNodeId: turn.turnInput.rootNodeId,
            kind,
            status,
            countsForRun: false,
            providerThreadId: turn.turnInput.providerThread.id,
            providerTurnId: turn.providerTurn.id,
            nativeItemRef: { driver: DIM_PROVIDER, nativeId: nativeItemId, strength: "strong" },
            runtimeRequestId: null,
            checkpointScopeId: null,
            startedAt,
            completedAt,
          },
        });

      // Progress offsets count Unicode scalars, so slice by code point rather than UTF-16.
      const scalarPrefix = (text: string, count: number) =>
        Array.from(text).slice(0, count).join("");

      /** Published text followed by the request's unpublished tail, unless newer commits make it stale. */
      const withLiveTail = (committed: string, live: string, offset: number) =>
        Array.from(committed).length <= offset ? scalarPrefix(committed, offset) + live : committed;

      /**
       * The user turn's Dim content: its text, then every supported image as a native base64
       * block. Non-image attachments reach the agent through the text's saved-path lines.
       */
      const userContent = Effect.fn("DimAdapter.userContent")(function* (
        text: string,
        attachments: ReadonlyArray<ChatAttachment>,
      ) {
        const content: Array<Record<string, unknown>> = [{ type: "text", text }];
        let encodedBytes = 0;
        for (const attachment of attachments) {
          if (!isProviderNativeImageAttachment(attachment)) continue;
          if (
            encodedBytes + dimBase64Length(attachment.sizeBytes) >
            DIM_SUBMIT_IMAGE_BASE64_BUDGET
          ) {
            continue;
          }
          const path = host.resolveAttachmentPath(attachment);
          if (path === null) continue;
          const bytes = yield* fileSystem
            .readFile(path)
            .pipe(Effect.orElseSucceed(() => undefined));
          if (bytes === undefined) continue;
          encodedBytes += dimBase64Length(bytes.byteLength);
          content.push({
            type: "image",
            source: {
              type: "base64",
              mediaType: attachment.mimeType.toLowerCase(),
              data: Buffer.from(bytes).toString("base64"),
            },
          });
        }
        return content;
      });

      const emitAssistant = Effect.fn("DimAdapter.emitAssistant")(function* (
        turn: ActiveDimTurn,
        requestId: string,
        streaming: boolean,
        status: OrchestrationV2TurnItem["status"],
      ) {
        const state = turn.textByRequest.get(requestId);
        if (state === undefined) return;
        const live = turn.progressByRequest.get(requestId);
        const shown =
          streaming && live !== undefined
            ? withLiveTail(state.text, live.text, live.textOffset)
            : state.text;
        if (shown.trim() === "") return;
        const nativeItemId = `${threadState?.sessionId ?? ""}:text:${requestId}`;
        const emittedAt = yield* DateTime.now;
        const messageId = idAllocator.derive.messageFromProviderItem({
          driver: DIM_PROVIDER,
          nativeItemId,
        });
        yield* emitNode(
          turn,
          nativeItemId,
          "assistant_message",
          streaming ? "running" : status === "completed" ? "completed" : "failed",
          state.startedAt,
          streaming ? null : emittedAt,
        );
        yield* emit({
          type: "turn_item.updated",
          driver: DIM_PROVIDER,
          turnItem: {
            ...itemBase(turn, nativeItemId, state.startedAt, emittedAt),
            status,
            title: null,
            completedAt: streaming ? null : emittedAt,
            type: "assistant_message",
            messageId,
            text: shown,
            streaming,
          },
        });
        yield* emit({
          type: "message.updated",
          driver: DIM_PROVIDER,
          message: {
            id: messageId,
            threadId: turn.turnInput.threadId,
            runId: turn.turnInput.runId,
            nodeId: idAllocator.derive.nodeFromProviderItem({
              driver: DIM_PROVIDER,
              nativeItemId,
            }),
            role: "assistant",
            text: shown,
            attachments: [],
            streaming,
            createdBy: "agent",
            creationSource: "provider",
            createdAt: state.startedAt,
            updatedAt: emittedAt,
          },
        });
      });

      const emitReasoning = Effect.fn("DimAdapter.emitReasoning")(function* (
        turn: ActiveDimTurn,
        requestId: string,
        streaming: boolean,
        status: OrchestrationV2TurnItem["status"],
      ) {
        const state = turn.thinkingByRequest.get(requestId);
        if (state === undefined) return;
        const live = turn.progressByRequest.get(requestId);
        const shown =
          streaming && live !== undefined
            ? withLiveTail(state.text, live.thinking, live.thinkingOffset)
            : state.text;
        if (shown.trim() === "") return;
        const nativeItemId = `${threadState?.sessionId ?? ""}:thinking:${requestId}`;
        const emittedAt = yield* DateTime.now;
        yield* emitNode(
          turn,
          nativeItemId,
          "reasoning",
          streaming ? "running" : status === "completed" ? "completed" : "failed",
          state.startedAt,
          streaming ? null : emittedAt,
        );
        yield* emit({
          type: "turn_item.updated",
          driver: DIM_PROVIDER,
          turnItem: {
            ...itemBase(turn, nativeItemId, state.startedAt, emittedAt),
            status,
            title: null,
            completedAt: streaming ? null : emittedAt,
            type: "reasoning",
            text: shown,
            streaming,
          },
        });
      });

      /** Coalesce a turn's persisted deltas; each flush carries the text so far. */
      const scheduleStreamFlush = Effect.fn("DimAdapter.scheduleStreamFlush")(function* (
        turn: ActiveDimTurn,
        kind: "text" | "thinking",
        requestId: string,
      ) {
        const states = kind === "text" ? turn.textByRequest : turn.thinkingByRequest;
        const state = states.get(requestId);
        if (state === undefined || state.completed || state.flushScheduled) return;
        state.flushScheduled = true;
        state.flushFiber = yield* Effect.sleep(Duration.millis(STREAM_FLUSH_MS)).pipe(
          Effect.andThen(
            Effect.suspend(() => {
              state.flushScheduled = false;
              state.flushFiber = null;
              if (state.completed) return Effect.void;
              return kind === "text"
                ? emitAssistant(turn, requestId, true, "running")
                : emitReasoning(turn, requestId, true, "running");
            }),
          ),
          Effect.forkIn(scope),
        );
      });

      const emitToolItem = Effect.fn("DimAdapter.emitToolItem")(function* (
        turn: ActiveDimTurn,
        tool: ToolItemState,
        completedAt: DateTime.Utc | null,
      ) {
        const emittedAt = completedAt ?? (yield* DateTime.now);
        const kind = tool.mcp === undefined ? dimToolItemKind(tool.name) : "dynamic_tool";
        yield* emitNode(
          turn,
          tool.nativeItemId,
          "tool_call",
          tool.status === "running"
            ? "running"
            : tool.status === "failed"
              ? "failed"
              : tool.status === "completed"
                ? "completed"
                : tool.status === "interrupted"
                  ? "interrupted"
                  : "cancelled",
          tool.startedAt,
          completedAt,
        );
        const base = {
          ...itemBase(turn, tool.nativeItemId, tool.startedAt, emittedAt),
          status: tool.status,
          title: dimToolTitle(tool.name, tool.input),
          completedAt,
        };
        // Code Mode children have no row of their own, so their calls read in the parent's output.
        const output =
          tool.childActivity.length === 0
            ? tool.output
            : [tool.childActivity.join("\n"), tool.output].filter(Boolean).join("\n");
        if (kind === "command_execution") {
          const input = tool.input["command"];
          yield* emit({
            type: "turn_item.updated",
            driver: DIM_PROVIDER,
            turnItem: {
              ...base,
              type: "command_execution",
              input: typeof input === "string" ? input : "",
              ...(output === undefined ? {} : { output }),
              ...(tool.status === "failed" ? { outputIndicatesFailure: true } : {}),
            },
          });
          return;
        }
        if (kind === "file_change") {
          const path = recordString(tool.input, "path") ?? "file";
          const content = recordString(tool.input, "content");
          const diff = recordString(tool.structured, "diff");
          yield* emit({
            type: "turn_item.updated",
            driver: DIM_PROVIDER,
            turnItem: {
              ...base,
              type: "file_change",
              fileName: path,
              ...(content === undefined ? {} : { newStr: content }),
              ...(diff === undefined ? {} : { diffStr: diff }),
            },
          });
          return;
        }
        if (kind === "file_search") {
          const pattern = recordString(tool.input, "pattern");
          const results = dimFileSearchResults(tool.input, output, tool.structured);
          yield* emit({
            type: "turn_item.updated",
            driver: DIM_PROVIDER,
            turnItem: {
              ...base,
              type: "file_search",
              ...(pattern === undefined ? {} : { pattern }),
              ...(results === undefined ? {} : { results }),
            },
          });
          return;
        }
        if (kind === "web_search") {
          // `patterns` would replace the title's "Searched web for" with the bare query.
          const snippet = dimSearchPreview(output);
          yield* emit({
            type: "turn_item.updated",
            driver: DIM_PROVIDER,
            turnItem: {
              ...base,
              type: "web_search",
              ...(snippet === undefined ? {} : { results: [{ snippet }] }),
            },
          });
          return;
        }
        const mcp = tool.mcp === undefined ? undefined : dimMcpToolPresentation(tool.mcp);
        yield* emit({
          type: "turn_item.updated",
          driver: DIM_PROVIDER,
          turnItem: {
            ...base,
            ...mcp,
            type: "dynamic_tool",
            toolName: mcp?.toolName ?? tool.name,
            input: tool.input,
            ...(output === undefined ? {} : { output }),
          },
        });
      });

      const compactionTitle = (status: OrchestrationV2TurnItem["status"]): string =>
        status === "running"
          ? "Compacting context..."
          : status === "failed"
            ? "Context compaction failed"
            : status === "cancelled"
              ? "Context compaction stopped"
              : "Context compacted";

      const emitCompactionItem = Effect.fn("DimAdapter.emitCompactionItem")(function* (
        turn: ActiveDimTurn,
        status: OrchestrationV2TurnItem["status"],
        details: { readonly summary?: string } = {},
      ) {
        const emittedAt = yield* DateTime.now;
        const nativeItemId = `compaction:${turn.providerTurn.id}`;
        yield* emitNode(
          turn,
          nativeItemId,
          "system",
          status === "running" ? "running" : status,
          turn.startedAt,
          status === "running" ? null : emittedAt,
        );
        yield* emit({
          type: "turn_item.updated",
          driver: DIM_PROVIDER,
          turnItem: {
            ...itemBase(turn, nativeItemId, turn.startedAt, emittedAt),
            status,
            title: compactionTitle(status),
            completedAt: status === "running" ? null : emittedAt,
            type: "compaction",
            driver: DIM_PROVIDER,
            ...details,
          },
        });
      });

      const readContextUsage = Effect.fn("DimAdapter.readContextUsage")(function* (
        sessionId: string,
      ) {
        const reply = yield* connection
          .request(
            "session.context.usage",
            { sessionId, branchId: DIM_BRANCH },
            { timeout: DIM_CONTEXT_USAGE_TIMEOUT },
          )
          .pipe(Effect.orElseSucceed(() => undefined));
        if (reply === undefined || !isRecord(reply)) return undefined;
        const used = recordNumber(reply, "estimatedInputTokens");
        if (used === undefined) return undefined;
        const window = recordNumber(reply, "contextWindow");
        const output = recordNumber(reply, "outputTokens");
        const threshold = recordNumber(reply, "thresholdTokens");
        return {
          usedTokens: Math.max(0, Math.round(used)),
          ...(window === undefined ? {} : { maxTokens: Math.max(0, Math.round(window)) }),
          ...(output === undefined ? {} : { outputTokens: Math.max(0, Math.round(output)) }),
          ...(threshold === undefined || threshold <= 0
            ? {}
            : { autoCompactThreshold: Math.round(threshold) }),
          updatedAt: DateTime.formatIso(yield* DateTime.now),
        };
      });

      const finalizeTurn = Effect.fn("DimAdapter.finalizeTurn")(function* (end: {
        status: string;
        reason: string | null;
      }) {
        const turn = activeTurn;
        if (turn === null) return;
        activeTurn = null;
        const completedAt = yield* DateTime.now;
        const interrupted = turn.stopSent || turn.pendingStopReason !== null;
        const status =
          end.status === "completed"
            ? "completed"
            : end.status === "failed"
              ? "failed"
              : interrupted
                ? "interrupted"
                : "cancelled";
        for (const state of [...turn.textByRequest.values(), ...turn.thinkingByRequest.values()]) {
          if (state.flushFiber != null) {
            yield* Fiber.interrupt(state.flushFiber);
            state.flushFiber = null;
            state.flushScheduled = false;
          }
        }
        for (const [requestId, state] of turn.textByRequest) {
          if (!state.completed) {
            state.completed = true;
            yield* emitAssistant(
              turn,
              requestId,
              false,
              status === "completed" ? "completed" : status === "failed" ? "failed" : "cancelled",
            );
          }
        }
        for (const [requestId, state] of turn.thinkingByRequest) {
          if (!state.completed) {
            state.completed = true;
            yield* emitReasoning(
              turn,
              requestId,
              false,
              status === "completed" ? "completed" : status === "failed" ? "failed" : "cancelled",
            );
          }
        }
        for (const tool of turn.toolItems.values()) {
          if (tool.status !== "running") continue;
          tool.status = interrupted ? "interrupted" : "cancelled";
          yield* emitToolItem(turn, tool, completedAt);
        }
        for (const steer of turn.steers.values()) {
          if (steer.done) continue;
          steer.done = true;
          yield* emit({
            type: "steer.updated",
            driver: DIM_PROVIDER,
            threadId: turn.turnInput.threadId,
            runId: turn.turnInput.runId,
            messageId: steer.messageId,
            status: interrupted ? "cancelled" : "completed",
          });
        }
        for (const question of pendingQuestions.values()) {
          pendingQuestions.delete(String(question.requestId));
          yield* settleQuestion(question, "cancelled");
        }
        const failure =
          status === "failed"
            ? (turn.lastFailure ?? dimProviderFailure({ error: end.reason }))
            : null;
        const tokenUsage =
          threadState === null ? undefined : yield* readContextUsage(threadState.sessionId);
        yield* emit({
          type: "provider_turn.updated",
          driver: DIM_PROVIDER,
          threadId: turn.turnInput.threadId,
          providerTurn: {
            ...turn.providerTurn,
            ...(tokenUsage === undefined ? {} : { tokenUsage }),
            status:
              status === "completed"
                ? "completed"
                : status === "failed"
                  ? "failed"
                  : status === "interrupted"
                    ? "interrupted"
                    : "cancelled",
            completedAt,
          },
        });
        if (threadState !== null) {
          threadState.providerThread = {
            ...threadState.providerThread,
            status: "idle",
            updatedAt: completedAt,
          };
          yield* emit({
            type: "provider_thread.updated",
            driver: DIM_PROVIDER,
            providerThread: threadState.providerThread,
          });
        }
        yield* updateSession(failure === null ? "ready" : "error", failure?.message ?? null);
        const terminalStatus =
          status === "completed"
            ? "completed"
            : status === "interrupted"
              ? "interrupted"
              : "cancelled";
        if (failure !== null) {
          const failureNativeId = `terminal-failure:${turn.providerTurn.id}`;
          const failureItem = {
            ...itemBase(turn, failureNativeId, completedAt, completedAt),
            status: "failed" as const,
            title: null,
            completedAt,
            type: "error" as const,
            failure,
          };
          yield* emit({ type: "turn_item.updated", driver: DIM_PROVIDER, turnItem: failureItem });
          yield* emit({
            type: "turn.terminal",
            driver: DIM_PROVIDER,
            providerThreadId: turn.turnInput.providerThread.id,
            providerTurnId: turn.providerTurn.id,
            runOrdinal: turn.turnInput.runOrdinal,
            failureItemOrdinal: itemOrdinal(turn, failureNativeId),
            status: "failed",
            failure,
            threadDisposition: "reusable",
          });
        } else {
          yield* emit({
            type: "turn.terminal",
            driver: DIM_PROVIDER,
            providerThreadId: turn.turnInput.providerThread.id,
            providerTurnId: turn.providerTurn.id,
            runOrdinal: turn.turnInput.runOrdinal,
            status: terminalStatus,
            failure: null,
            threadDisposition: "reusable",
          });
        }
      });

      const sendStop = Effect.fn("DimAdapter.sendStop")(function* (
        turn: ActiveDimTurn,
        reason: string,
      ) {
        const session = threadState;
        if (session === null) return;
        turn.stopSent = true;
        turn.pendingStopReason = null;
        yield* connection.request("session.stop", {
          sessionId: session.sessionId,
          branchId: DIM_BRANCH,
          reason,
        });
      });

      /** Ends a held wake no run will show; the daemon would otherwise run it unseen. */
      const dropWake = Effect.fn("DimAdapter.dropWake")(function* (wake: DimWake, reason: string) {
        if (pendingWake !== wake) return;
        pendingWake = null;
        if (!wake.running) return;
        yield* connection.request("session.stop", {
          sessionId: wake.sessionId,
          branchId: DIM_BRANCH,
          reason,
        });
      });
      const dropWakeQuietly = (wake: DimWake, reason: string) =>
        dropWake(wake, reason).pipe(
          Effect.catch((cause) => Effect.logWarning("Dim did not stop a dropped turn", { cause })),
        );

      // Dim wakes the session when a background command ends uncancelled, so a Stop cancels them.
      const stopBackgroundTasks = Effect.fn("DimAdapter.stopBackgroundTasks")(function* () {
        const session = threadState;
        if (session === null) return;
        yield* Effect.forEach(
          [...backgroundTasks.keys()],
          (taskId) =>
            connection
              .request("session.exec.stop", {
                sessionId: session.sessionId,
                branchId: DIM_BRANCH,
                taskId,
              })
              .pipe(
                Effect.catch((cause) =>
                  Effect.logWarning("Dim did not stop a background task", { taskId, cause }),
                ),
              ),
          { discard: true },
        );
      });

      const updateBackgroundTasks = Effect.fn("DimAdapter.updateBackgroundTasks")(function* () {
        if (threadState === null) return;
        threadState.providerThread = {
          ...threadState.providerThread,
          pendingBackgroundTasks: [...backgroundTasks.entries()].map(([taskId, task]) => ({
            kind: "command" as const,
            taskId,
            ...(task.description === null ? {} : { description: task.description }),
            ...(task.nativeItemId === null ? {} : { nativeItemId: task.nativeItemId }),
          })),
          updatedAt: yield* DateTime.now,
        };
        yield* emit({
          type: "provider_thread.updated",
          driver: DIM_PROVIDER,
          providerThread: threadState.providerThread,
        });
      });

      /**
       * A Code Mode child invocation reports only its own tool call and result. Clients do not
       * nest items, so these fold into the parent call's output rather than become orphan rows.
       */
      const handleChildActivity = Effect.fn("DimAdapter.handleChildActivity")(function* (
        turn: ActiveDimTurn,
        parentCallId: string,
        name: string,
        data: unknown,
      ) {
        if (name !== "step/tool-call" && name !== "step/tool-result") return;
        const tool = turn.toolItems.get(parentCallId);
        if (tool === undefined) return;
        let appended = false;
        const append = (line: string) => {
          if (tool.childActivity.length >= DIM_MAX_CHILD_ACTIVITY_LINES) return;
          tool.childActivity.push(dimChildActivityLine(line));
          appended = true;
        };
        if (name === "step/tool-call") {
          for (const call of dimToolCalls(data)) {
            turn.childCallNames.set(call.callId, call.name);
            append(`→ ${call.name} ${encodeJsonValue(call.input)}`);
          }
        } else {
          for (const result of dimToolResults(data)) {
            const callName = turn.childCallNames.get(result.callId) ?? "tool";
            const outcome = result.isError
              ? `error: ${result.content}`
              : result.content.trim() === ""
                ? "ok"
                : result.content;
            append(`← ${callName}: ${outcome}`);
          }
        }
        // Nothing new folds in past the line cap, so the row would only repeat its full output.
        if (!appended) return;
        yield* emitToolItem(turn, tool, tool.status === "running" ? null : yield* DateTime.now);
      });

      const holdWake = Effect.fn("DimAdapter.holdWake")(function* (
        event: DimSessionEvent,
        name: string,
      ) {
        const isTurnStart = name === "turn/start";
        if (pendingWake !== null) {
          pendingWake.events.push(event);
          if (isTurnStart) pendingWake.running = true;
          if (name === "turn/end") pendingWake.running = false;
          return;
        }
        const session = threadState;
        const continuations = options.continuationRequests;
        if (!isTurnStart || session === null || continuations === undefined || closed) return;
        const wake: DimWake = { sessionId: session.sessionId, events: [event], running: true };
        pendingWake = wake;
        const drop = () => dropWakeQuietly(wake, "T3 will not show this turn");
        yield* continuations.offer({
          threadId: session.providerThread.appThreadId ?? input.threadId,
          providerThreadId: session.providerThread.id,
          driver: DIM_PROVIDER,
          detail: null,
          delivery: "adapter_buffered",
          dispatchIfCurrent: (dispatch) =>
            pendingWake === wake
              ? Effect.asSome(dispatch).pipe(Effect.tapError(drop))
              : Effect.succeedNone,
          clearIfCurrent: drop,
        });
      });

      const handleEvent = Effect.fn("DimAdapter.handleEvent")(function* (event: DimSessionEvent) {
        let turn = activeTurn;
        if (!isRecord(event.event.data)) return;
        const name = `${event.event.type}/${event.event.name}`;
        // Background exec outlives its turn, so these arrive with no active turn too.
        if (threadState !== null && (name === "exec/started" || name === "exec/ended")) {
          const taskId = recordString(event.event.data, "task_id");
          if (taskId === undefined) return;
          if (name === "exec/started") {
            const title = recordString(event.event.data, "title")?.trim();
            const description = recordString(event.event.data, "description")?.trim();
            const label = title !== undefined && title !== "" ? title : description;
            backgroundTasks.set(taskId, {
              description: label !== undefined && label !== "" ? label : null,
              nativeItemId: recordString(event.event.data, "call_id") ?? null,
            });
          } else {
            backgroundTasks.delete(taskId);
          }
          yield* updateBackgroundTasks();
          return;
        }
        if (threadState === null) return;
        if (turn === null) {
          yield* holdWake(event, name);
          return;
        }
        const data = event.event.data;
        const eventTurnId = recordString(data, "turn_id");
        const turnScoped = name === "turn/start" || name === "turn/end" || name.startsWith("step/");
        if (turnScoped && turn.dimTurnId === null && name !== "turn/start") return;
        if (
          turnScoped &&
          eventTurnId !== undefined &&
          turn.dimTurnId !== null &&
          eventTurnId !== turn.dimTurnId
        ) {
          return;
        }
        if (event.event.parentCallId !== null) {
          yield* handleChildActivity(turn, event.event.parentCallId, name, data);
          return;
        }
        if (name === "input/message") {
          const user = dimUserInput(data);
          if (user !== null && user.submissionId === turn.submissionId) {
            turn.inputEventId = event.event.id;
          }
          const steer = [...turn.steers.entries()].find(
            ([submissionId]) => user !== null && submissionId === user.submissionId,
          );
          if (steer !== undefined) steer[1].inputEventId = event.event.id;
          return;
        }
        if (name === "input/applied") {
          const inputId = recordString(data, "input_id");
          const mode = recordString(data, "mode");
          if (inputId !== undefined && inputId === turn.inputEventId && mode !== "steer") {
            turn.startApplied = true;
          }
          return;
        }
        if (name === "input/consumed") {
          const inputId = recordString(data, "input_id");
          if (inputId === undefined) return;
          for (const steer of turn.steers.values()) {
            if (steer.inputEventId === inputId && !steer.done) {
              steer.done = true;
              yield* emit({
                type: "steer.updated",
                driver: DIM_PROVIDER,
                threadId: turn.turnInput.threadId,
                runId: turn.turnInput.runId,
                messageId: steer.messageId,
                status: "completed",
              });
            }
          }
          return;
        }
        if (name === "turn/start") {
          const dimTurnId = recordString(data, "turn_id");
          if (dimTurnId === undefined) return;
          // Dim admits our queued input with input/applied, then starts the turn that consumes it.
          if (turn.dimTurnId !== null || !turn.startApplied) return;
          turn.dimTurnId = dimTurnId;
          turn.providerTurn = {
            ...turn.providerTurn,
            nativeTurnRef: { driver: DIM_PROVIDER, nativeId: dimTurnId, strength: "strong" },
          };
          yield* emit({
            type: "provider_turn.updated",
            driver: DIM_PROVIDER,
            threadId: turn.turnInput.threadId,
            providerTurn: turn.providerTurn,
          });
          if (turn.pendingStopReason !== null) {
            yield* sendStop(turn, turn.pendingStopReason).pipe(
              Effect.catch((cause) =>
                Effect.logWarning("Dim did not accept a deferred stop", { dimTurnId, cause }),
              ),
            );
          }
          return;
        }
        if (name === "context/compaction-start") {
          if (turn.compact) yield* emitCompactionItem(turn, "running");
          return;
        }
        if (name === "context/compaction") {
          if (!turn.compact) return;
          const status = recordString(data, "status");
          const error = recordString(data, "error") ?? recordString(data, "reason");
          if (status === "completed" || status === "skipped") {
            yield* emitCompactionItem(turn, "completed");
            yield* finalizeTurn({ status: "completed", reason: null });
            return;
          }
          if (status === "failed") {
            turn.lastFailure = dimProviderFailure({ error: error ?? null });
            yield* emitCompactionItem(turn, "failed");
            yield* finalizeTurn({ status: "failed", reason: error ?? null });
            return;
          }
          if (status === "cancelled") {
            yield* emitCompactionItem(turn, "cancelled");
            yield* finalizeTurn({ status: "cancelled", reason: error ?? null });
            return;
          }
          return;
        }
        if (name === "step/text") {
          const delta = dimDelta(data);
          if (delta === null) return;
          const now = yield* DateTime.now;
          const existing = turn.textByRequest.get(delta.requestId);
          if (existing === undefined) {
            turn.textByRequest.set(delta.requestId, {
              text: delta.delta,
              startedAt: now,
              completed: false,
              flushScheduled: false,
              flushFiber: null,
            });
          } else {
            existing.text += delta.delta;
          }
          yield* scheduleStreamFlush(turn, "text", delta.requestId);
          return;
        }
        if (name === "step/thinking") {
          const delta = dimDelta(data);
          if (delta === null) return;
          const now = yield* DateTime.now;
          const existing = turn.thinkingByRequest.get(delta.requestId);
          if (existing === undefined) {
            turn.thinkingByRequest.set(delta.requestId, {
              text: delta.delta,
              startedAt: now,
              completed: false,
              flushScheduled: false,
              flushFiber: null,
            });
          } else {
            existing.text += delta.delta;
          }
          yield* scheduleStreamFlush(turn, "thinking", delta.requestId);
          return;
        }
        if (name === "step/model-output-end") {
          const end = dimModelOutputEnd(data);
          if (end === null) return;
          const text = turn.textByRequest.get(end.requestId);
          const thinking = turn.thinkingByRequest.get(end.requestId);
          for (const state of [text, thinking]) {
            if (state?.flushFiber != null) {
              yield* Fiber.interrupt(state.flushFiber);
              state.flushFiber = null;
              state.flushScheduled = false;
            }
            if (state !== undefined) state.completed = true;
          }
          const itemStatus =
            end.status === "completed"
              ? "completed"
              : end.status === "failed"
                ? "failed"
                : "cancelled";
          if (end.status === "failed") {
            turn.lastFailure = dimProviderFailure({
              error: end.detail,
              failure: end.failure,
            });
          }
          yield* emitAssistant(turn, end.requestId, false, itemStatus);
          yield* emitReasoning(turn, end.requestId, false, itemStatus);
          return;
        }
        if (name === "step/tool-use-start") {
          const callId = recordString(data, "call_id");
          const toolName = recordString(data, "name");
          if (callId === undefined || toolName === undefined) return;
          if (toolName === "ask_user" || turn.toolItems.has(callId)) return;
          const startedAt = yield* DateTime.now;
          const mcp = dimMcpIdentity(recordField(data, "mcp"));
          turn.toolItems.set(callId, {
            nativeItemId: `tool:${callId}`,
            name: toolName,
            startedAt,
            input: {},
            ...(mcp === undefined ? {} : { mcp }),
            status: "running",
            childActivity: [],
          });
          yield* emitToolItem(turn, turn.toolItems.get(callId)!, null);
          return;
        }
        if (name === "step/tool-use") {
          const call = dimToolUse(data);
          if (call === null || call.name === "ask_user") return;
          const existing = turn.toolItems.get(call.callId);
          if (existing === undefined) {
            const startedAt = yield* DateTime.now;
            turn.toolItems.set(call.callId, {
              nativeItemId: `tool:${call.callId}`,
              name: call.name,
              startedAt,
              input: call.input,
              ...(call.mcp === undefined ? {} : { mcp: call.mcp }),
              status: "running",
              childActivity: [],
            });
          } else {
            existing.input = call.input;
            if (call.mcp !== undefined) existing.mcp = call.mcp;
          }
          yield* emitToolItem(turn, turn.toolItems.get(call.callId)!, null);
          return;
        }
        if (name === "step/tool-call") {
          const dimRequestId = recordString(data, "request_id");
          if (dimRequestId === undefined) return;
          for (const call of dimToolCalls(data)) {
            if (call.name !== "ask_user") continue;
            const questions = dimAskUserQuestions(call.input);
            if (questions === null) continue;
            yield* emitQuestion(turn, dimRequestId, call.callId, questions);
          }
          return;
        }
        if (name === "step/tool-result") {
          const completedAt = yield* DateTime.now;
          const dimRequestId = recordString(data, "request_id");
          for (const result of dimToolResults(data)) {
            if (dimRequestId !== undefined) {
              const question = findPendingQuestion(dimRequestId, result.callId);
              if (question !== undefined) {
                pendingQuestions.delete(String(question.requestId));
                yield* settleQuestion(
                  question,
                  turn.stopSent || turn.pendingStopReason !== null ? "cancelled" : "resolved",
                );
              }
            }
            const tool = turn.toolItems.get(result.callId);
            if (tool === undefined) continue;
            tool.status = result.isError
              ? turn.stopSent || turn.pendingStopReason !== null
                ? "interrupted"
                : "failed"
              : "completed";
            tool.output = result.content;
            tool.structured = result.structured;
            yield* emitToolItem(turn, tool, completedAt);
          }
          return;
        }
        if (name === "turn/end") {
          const end = dimTurnEnd(data);
          if (end === null) return;
          yield* finalizeTurn(end);
          return;
        }
      });

      const handleApprovalRequest = Effect.fn("DimAdapter.handleApprovalRequest")(function* (
        params: unknown,
      ) {
        if (!isRecord(params)) return;
        const nativeRequestId = recordString(params, "requestId");
        const call = isRecord(params["call"]) ? params["call"] : null;
        if (nativeRequestId === undefined || call === null) return;
        const name = recordString(call, "name") ?? "tool";
        const callInput = isRecord(call["input"]) ? call["input"] : {};
        const mcp = dimMcpIdentity(recordField(call, "mcp"));
        const reason = recordString(params, "reason");
        const createdAt = yield* DateTime.now;
        const sourceTurnId = recordString(recordField(params, "source"), "turn_id");
        const active = activeTurn;
        // An approval from a turn this adapter does not own stays off the T3 turn.
        const turn =
          active !== null && sourceTurnId !== undefined && active.dimTurnId === sourceTurnId
            ? active
            : null;
        const requestId = yield* idAllocator.allocate.runtimeRequest({
          driver: DIM_PROVIDER,
          ...(turn === null ? {} : { providerTurnId: turn.providerTurn.id }),
          nativeRequestId,
        });
        const requestKind = dimApprovalKind(name, callInput);
        const resourceAccess =
          name === DIM_RESOURCE_ACCESS_TOOL ? dimResourceAccess(callInput) : null;
        const resourceWriteBlocked =
          resourceAccess !== null &&
          resourceAccess.mode === "write" &&
          appliedPreset === "read-only";
        const resourcePath =
          resourceAccess === null ? null : dimResourceGrantPath(reason, resourceAccess);
        const sessionGrantWarning = dimSessionGrantWarning({ name, callInput });
        const approvalSessionId = threadState?.sessionId ?? recordString(params, "sessionId");
        const sessionGrant =
          resourceAccess === null &&
          dimFileGrantTarget({ name, callInput }) !== null &&
          approvalSessionId !== undefined &&
          (yield* sessionGrantOffered(approvalSessionId, recordString(params, "env")));
        const threadId = turn?.turnInput.threadId ?? input.threadId;
        const providerThreadId = threadState?.providerThread.id ?? null;
        const nativeRef = {
          driver: DIM_PROVIDER,
          nativeId: nativeRequestId,
          strength: "strong" as const,
        };
        const runtimeRequest: OrchestrationV2RuntimeRequest = {
          id: requestId,
          nodeId: idAllocator.derive.approvalNode({ requestId }),
          providerTurnId: turn?.providerTurn.id ?? null,
          nativeRequestRef: nativeRef,
          kind: requestKind,
          status: "pending",
          responseCapability: { type: "live", providerSessionId: sessionEntity.id },
          createdAt,
          resolvedAt: null,
        };
        const node: OrchestrationV2ExecutionNode = {
          id: runtimeRequest.nodeId,
          threadId,
          runId: turn?.turnInput.runId ?? null,
          parentNodeId: turn?.turnInput.rootNodeId ?? null,
          rootNodeId: turn?.turnInput.rootNodeId ?? runtimeRequest.nodeId,
          kind: "approval_request",
          status: "waiting",
          countsForRun: false,
          providerThreadId,
          providerTurnId: turn?.providerTurn.id ?? null,
          nativeItemRef: nativeRef,
          runtimeRequestId: requestId,
          checkpointScopeId: null,
          startedAt: createdAt,
          completedAt: null,
        };
        const turnItem: OrchestrationV2TurnItem = {
          id: idAllocator.derive.approvalTurnItem({ requestId }),
          threadId,
          runId: turn?.turnInput.runId ?? null,
          nodeId: node.id,
          providerThreadId,
          providerTurnId: turn?.providerTurn.id ?? null,
          nativeItemRef: nativeRef,
          parentItemId: null,
          ordinal: turn === null ? 0 : itemOrdinal(turn, `approval:${nativeRequestId}`),
          status: "waiting",
          title: dimToolTitle(name, callInput) ?? name,
          startedAt: createdAt,
          completedAt: null,
          updatedAt: createdAt,
          type: "approval_request",
          requestId,
          requestKind,
          prompt:
            resourceAccess === null
              ? dimApprovalPrompt({
                  name,
                  callInput,
                  ...(mcp === undefined ? {} : { mcp }),
                })
              : dimResourceAccessPrompt({
                  access: resourceAccess,
                  resolvedPath: resourcePath,
                  ...(reason === undefined ? {} : { reason }),
                  blockedByReadOnly: resourceWriteBlocked,
                }),
          appName: dimApprovalAppName(mcp),
          ...(reason === undefined ? {} : { reason: resourceAccess?.reason ?? reason }),
          options: dimApprovalOptions({
            resourceAccess,
            resourceWriteBlocked,
            sessionGrant,
            ...(sessionGrantWarning === undefined ? {} : { sessionGrantWarning }),
          }),
        };
        pendingApprovals.set(nativeRequestId, {
          nativeRequestId,
          requestId,
          resourceAccess,
          resourceWriteBlocked,
          sessionGrant,
          answer: null,
          refusal: null,
          runtimeRequest,
          node,
          turnItem,
        });
        // The card carries the prompt and options; the request must not become answerable first.
        yield* emit({ type: "node.updated", driver: DIM_PROVIDER, node });
        yield* emit({ type: "turn_item.updated", driver: DIM_PROVIDER, turnItem });
        yield* emit({
          type: "runtime_request.updated",
          driver: DIM_PROVIDER,
          threadId,
          runtimeRequest,
        });
      });

      const settleApproval = Effect.fn("DimAdapter.settleApproval")(function* (
        approval: PendingApproval,
        status: "resolved" | "cancelled",
        resolution: {
          readonly decision?: ProviderApprovalDecision;
          readonly feedback?: string;
        } = {},
      ) {
        const resolvedAt = yield* DateTime.now;
        approval.runtimeRequest = {
          ...approval.runtimeRequest,
          status,
          resolvedAt,
          ...(resolution.decision === undefined ? {} : { decision: resolution.decision }),
          ...(resolution.feedback === undefined ? {} : { feedback: resolution.feedback }),
        };
        approval.node = {
          ...approval.node,
          status: status === "cancelled" ? "cancelled" : "completed",
          completedAt: resolvedAt,
        };
        approval.turnItem = {
          ...approval.turnItem,
          status: status === "cancelled" ? "cancelled" : "completed",
          completedAt: resolvedAt,
          updatedAt: resolvedAt,
        };
        yield* emit({
          type: "runtime_request.updated",
          driver: DIM_PROVIDER,
          threadId: approval.node.threadId,
          runtimeRequest: approval.runtimeRequest,
        });
        yield* emit({ type: "node.updated", driver: DIM_PROVIDER, node: approval.node });
        yield* emit({
          type: "turn_item.updated",
          driver: DIM_PROVIDER,
          turnItem: approval.turnItem,
        });
      });

      /** The card is gone once T3 has the answer, so a changed outcome is told as a notice. */
      const emitApprovalNotice = Effect.fn("DimAdapter.emitApprovalNotice")(function* (
        approval: PendingApproval,
        message: string,
      ) {
        const emittedAt = yield* DateTime.now;
        const nativeItemId = `approval-notice:${approval.nativeRequestId}`;
        const turn =
          activeTurn !== null &&
          approval.node.providerTurnId !== null &&
          activeTurn.providerTurn.id === approval.node.providerTurnId
            ? activeTurn
            : null;
        yield* emit({
          type: "turn_item.updated",
          driver: DIM_PROVIDER,
          turnItem: {
            id: idAllocator.derive.turnItemFromProviderItem({
              driver: DIM_PROVIDER,
              nativeItemId,
            }),
            threadId: approval.node.threadId,
            runId: approval.node.runId,
            nodeId: null,
            providerThreadId: approval.node.providerThreadId,
            providerTurnId: approval.node.providerTurnId,
            nativeItemRef: { driver: DIM_PROVIDER, nativeId: nativeItemId, strength: "weak" },
            parentItemId: null,
            ordinal:
              turn === null ? approval.turnItem.ordinal + 1 : itemOrdinal(turn, nativeItemId),
            status: "completed",
            title: null,
            startedAt: emittedAt,
            completedAt: emittedAt,
            updatedAt: emittedAt,
            type: "system_notice",
            message,
            level: "warning",
          },
        });
      });

      const handleApprovalCancelled = Effect.fn("DimAdapter.handleApprovalCancelled")(function* (
        params: unknown,
      ) {
        const nativeRequestId = recordString(params, "requestId");
        if (nativeRequestId === undefined) return;
        const approval = pendingApprovals.get(nativeRequestId);
        if (approval === undefined) return;
        pendingApprovals.delete(nativeRequestId);
        yield* settleApproval(approval, "cancelled");
      });

      const findPendingQuestion = (dimRequestId: string, callId: string) =>
        [...pendingQuestions.values()].find(
          (entry) => entry.dimRequestId === dimRequestId && entry.callId === callId,
        );

      const emitQuestion = Effect.fn("DimAdapter.emitQuestion")(function* (
        turn: ActiveDimTurn | null,
        dimRequestId: string,
        callId: string,
        questions: ReadonlyArray<OrchestrationV2UserInputQuestion>,
      ) {
        if (findPendingQuestion(dimRequestId, callId) !== undefined) return;
        const createdAt = yield* DateTime.now;
        const nativeRequestId = `${dimRequestId}:${callId}`;
        const requestId = yield* idAllocator.allocate.runtimeRequest({
          driver: DIM_PROVIDER,
          ...(turn === null ? {} : { providerTurnId: turn.providerTurn.id }),
          nativeRequestId,
        });
        const threadId =
          turn?.turnInput.threadId ?? threadState?.providerThread.appThreadId ?? input.threadId;
        const providerThreadId = threadState?.providerThread.id ?? null;
        const providerTurnId = turn?.providerTurn.id ?? null;
        const nativeRef = {
          driver: DIM_PROVIDER,
          nativeId: nativeRequestId,
          strength: "strong" as const,
        };
        const runtimeRequest: OrchestrationV2RuntimeRequest = {
          id: requestId,
          nodeId: idAllocator.derive.approvalNode({ requestId }),
          providerTurnId,
          nativeRequestRef: nativeRef,
          kind: "user_input",
          status: "pending",
          responseCapability: { type: "live", providerSessionId: sessionEntity.id },
          createdAt,
          resolvedAt: null,
        };
        const node: OrchestrationV2ExecutionNode = {
          id: runtimeRequest.nodeId,
          threadId,
          runId: turn?.turnInput.runId ?? null,
          parentNodeId: turn?.turnInput.rootNodeId ?? null,
          rootNodeId: turn?.turnInput.rootNodeId ?? runtimeRequest.nodeId,
          kind: "user_input_request",
          status: "waiting",
          countsForRun: false,
          providerThreadId,
          providerTurnId,
          nativeItemRef: nativeRef,
          runtimeRequestId: requestId,
          checkpointScopeId: null,
          startedAt: createdAt,
          completedAt: null,
        };
        const turnItem: OrchestrationV2TurnItem = {
          id: idAllocator.derive.approvalTurnItem({ requestId }),
          threadId,
          runId: turn?.turnInput.runId ?? null,
          nodeId: node.id,
          providerThreadId,
          providerTurnId,
          nativeItemRef: nativeRef,
          parentItemId: null,
          ordinal: turn === null ? 0 : itemOrdinal(turn, `question:${nativeRequestId}`),
          status: "waiting",
          title: questions[0]?.header ?? "Question",
          startedAt: createdAt,
          completedAt: null,
          updatedAt: createdAt,
          type: "user_input_request",
          requestId,
          questions,
        };
        pendingQuestions.set(String(requestId), {
          dimRequestId,
          callId,
          requestId,
          questions,
          runtimeRequest,
          node,
          turnItem,
        });
        yield* emit({
          type: "runtime_request.updated",
          driver: DIM_PROVIDER,
          threadId,
          runtimeRequest,
        });
        yield* emit({ type: "node.updated", driver: DIM_PROVIDER, node });
        yield* emit({ type: "turn_item.updated", driver: DIM_PROVIDER, turnItem });
      });

      const settleQuestion = Effect.fn("DimAdapter.settleQuestion")(function* (
        question: PendingQuestion,
        status: "resolved" | "cancelled",
        resolution: {
          readonly decision?: ProviderApprovalDecision;
          readonly answers?: ProviderUserInputAnswers;
        } = {},
      ) {
        const resolvedAt = yield* DateTime.now;
        question.runtimeRequest = {
          ...question.runtimeRequest,
          status,
          resolvedAt,
          ...(resolution.decision === undefined ? {} : { decision: resolution.decision }),
          ...(resolution.answers === undefined ? {} : { answers: resolution.answers }),
        };
        question.node = {
          ...question.node,
          status: status === "cancelled" ? "cancelled" : "completed",
          completedAt: resolvedAt,
        };
        question.turnItem = {
          ...question.turnItem,
          status: status === "cancelled" ? "cancelled" : "completed",
          completedAt: resolvedAt,
          updatedAt: resolvedAt,
        };
        yield* emit({
          type: "runtime_request.updated",
          driver: DIM_PROVIDER,
          threadId: question.node.threadId,
          runtimeRequest: question.runtimeRequest,
        });
        yield* emit({ type: "node.updated", driver: DIM_PROVIDER, node: question.node });
        yield* emit({
          type: "turn_item.updated",
          driver: DIM_PROVIDER,
          turnItem: question.turnItem,
        });
      });

      const restorePendingQuestions = Effect.fn("DimAdapter.restorePendingQuestions")(function* (
        sessionId: string,
      ) {
        const reply = yield* connection
          .request("session.question.pending", { sessionId, branchId: DIM_BRANCH })
          .pipe(Effect.orElseSucceed(() => undefined));
        if (reply === undefined) return;
        for (const batch of recordArray(reply, "batches") ?? []) {
          if (!isRecord(batch)) continue;
          const dimRequestId = recordString(batch, "request_id");
          if (dimRequestId === undefined) continue;
          for (const call of dimToolCalls(batch)) {
            if (call.name !== "ask_user") continue;
            const questions = dimAskUserQuestions(call.input);
            if (questions === null) continue;
            yield* emitQuestion(null, dimRequestId, call.callId, questions);
          }
        }
      });

      const handleModelProgress = Effect.fn("DimAdapter.handleModelProgress")(function* (
        params: unknown,
      ) {
        const progress = dimModelProgress(params);
        if (progress === null) return;
        if (threadState !== null && progress.sessionId !== threadState.sessionId) return;
        const turn = activeTurn;
        if (turn === null || turn.dimTurnId === null) return;
        // Progress names the request it belongs to; a turn it does not match is another thread's.
        if (progress.turnId !== turn.dimTurnId || progress.requestId === null) return;
        const requestId = progress.requestId;
        turn.progressByRequest.set(requestId, {
          text: progress.text,
          textOffset: progress.textOffset,
          thinking: progress.thinking,
          thinkingOffset: progress.thinkingOffset,
        });
        const now = yield* DateTime.now;
        const ensureState = (states: Map<string, StreamState>) => {
          if (states.has(requestId)) return;
          states.set(requestId, {
            text: "",
            startedAt: now,
            completed: false,
            flushScheduled: false,
            flushFiber: null,
          });
        };
        if (progress.text !== "") {
          ensureState(turn.textByRequest);
          yield* scheduleStreamFlush(turn, "text", requestId);
        }
        if (progress.thinking !== "") {
          ensureState(turn.thinkingByRequest);
          yield* scheduleStreamFlush(turn, "thinking", requestId);
        }
      });

      /**
       * Dim writes the attached server's tools to the session's timeline only after attach returns,
       * and every request folds that timeline; an attach alone does not say what the model sees.
       */
      const noteMcpAdoption = Effect.fn("DimAdapter.noteMcpAdoption")(function* (
        event: DimSessionEvent,
      ) {
        if (event.event.type !== "context" || event.event.name !== "configured") return;
        // T3 submits on `main`; another native branch's config says nothing about this turn.
        if (event.branchId !== DIM_BRANCH) return;
        if (mcpBindingId === null) return;
        const tools = recordArray(event.event.data, "tools");
        // A daemon without the identity feature projects no tool list; there is nothing to read.
        if (tools === undefined) return;
        const serverId = `temporary:${mcpBindingId}:t3`;
        // T3 never named the binding before this mount, so another session's T3 tools cannot match.
        const holdsBinding = tools.some((tool) => {
          if (!isRecord(tool)) return false;
          const mcp = recordField(tool, "mcp");
          return isRecord(mcp) && recordString(mcp, "serverId") === serverId;
        });
        const wait = mcpAdoptionWait;
        const ours = event.sessionId === mcpAttachedFor || event.sessionId === wait?.sessionId;
        if (!holdsBinding) {
          // A later config without this binding is the timeline saying its tools are gone.
          if (mcpAdoptedFor === event.sessionId) mcpAdoptedFor = null;
          return;
        }
        if (ours) {
          mcpAdoptedFor = event.sessionId;
          mcpUnconfirmedFor = null;
        }
        if (wait?.sessionId === event.sessionId && wait.bindingId === mcpBindingId) {
          mcpAdoptionWait = null;
          yield* Deferred.succeed(wait.adopted, void 0);
        }
      });

      const handleNotice = Effect.fn("DimAdapter.handleNotice")(function* (notice: DimNotice) {
        if (notice.method === "session.event") {
          const event = dimEvent(notice.params);
          if (event === null) return;
          // Settle the adoption wait by its own session id, before the thread filter drops it.
          yield* noteMcpAdoption(event);
          if (threadState !== null && event.sessionId !== threadState.sessionId) return;
          if (!rememberEvent(event.event.id)) return;
          yield* eventPermit.withPermits(1)(handleEvent(event));
          return;
        }
        if (notice.method === "session.model.progress") {
          yield* handleModelProgress(notice.params);
          return;
        }
        if (notice.method === "session.state") {
          const state = dimState(notice.params);
          if (state === null) return;
          if (threadState !== null && state.sessionId !== threadState.sessionId) return;
          if (state.running && activeTurn !== null) {
            yield* updateSession("running");
          } else if (!state.running && activeTurn === null) {
            yield* updateSession("ready");
          }
          return;
        }
        if (notice.method === "approval.request") {
          const sessionId = recordString(notice.params, "sessionId");
          if (
            sessionId !== undefined &&
            threadState !== null &&
            sessionId !== threadState.sessionId
          )
            return;
          yield* handleApprovalRequest(notice.params);
          return;
        }
        if (notice.method === "approval.cancelled") {
          yield* handleApprovalCancelled(notice.params);
          return;
        }
        if (notice.method === "session.closed") {
          const sessionId = recordString(notice.params, "sessionId");
          if (
            sessionId !== undefined &&
            threadState !== null &&
            sessionId !== threadState.sessionId
          )
            return;
          pendingWake = null;
          if (activeTurn !== null) {
            yield* finalizeTurn({ status: "cancelled", reason: "session closed" });
          }
          yield* updateSession("stopped");
          return;
        }
      });

      yield* Stream.runForEach(connection.notices, handleNotice).pipe(
        Effect.ensuring(
          Effect.gen(function* () {
            if (closed) return;
            yield* Queue.fail(
              events,
              new ProviderAdapter.ProviderAdapterEventStreamError({
                driver: DIM_PROVIDER,
                providerSessionId: input.providerSessionId,
                raisedByT3: false,
                cause: "Dim connection closed",
              }),
            );
          }),
        ),
        Effect.forkIn(scope),
      );

      const resolveDefaultModel = Effect.fn("DimAdapter.resolveDefaultModel")(function* (
        cwd: string,
      ) {
        const preview = yield* connection.request("session.model.preview", { cwd });
        const model = recordField(preview, "model");
        const providerId = recordString(model, "providerId");
        const modelId = recordString(model, "modelId");
        if (providerId === undefined || modelId === undefined) {
          return yield* protocolError("Dim session.model.preview returned no default model");
        }
        return { provider: providerId, modelId };
      });

      const applySelection = Effect.fn("DimAdapter.applySelection")(function* (
        selection: ModelSelection,
      ) {
        const session = threadState;
        if (session === null) return;
        const wanted = dimSelection(selection);
        const effortKey = wanted.effort;
        if (
          wanted.model === null &&
          effortKey === null &&
          appliedModel === null &&
          appliedEffort === null
        ) {
          return;
        }
        // "Dim default" names no model; the daemon's preview says which one it means.
        const model = wanted.model ?? (defaultModel ??= yield* resolveDefaultModel(session.cwd));
        const modelKey = `${model.provider}/${model.modelId}`;
        if (modelKey === appliedModel && effortKey === appliedEffort) return;
        yield* connection.request("session.model.update", {
          sessionId: session.sessionId,
          branchId: DIM_BRANCH,
          providerId: model.provider,
          modelId: model.modelId,
          ...(effortKey === null
            ? appliedEffort === null
              ? {}
              : { modelPreferences: { reasoningEffort: { action: "clear" } } }
            : { modelPreferences: { reasoningEffort: effortKey } }),
        });
        if (modelKey !== appliedModel) {
          sessionEntity = { ...sessionEntity, model: modelKey };
          yield* updateSession(sessionEntity.status);
        }
        appliedModel = modelKey;
        appliedEffort = effortKey;
      });

      /** Dim keeps the preset across turns; apply the runtime mode before a turn can run. */
      const ensurePreset = Effect.fn("DimAdapter.ensurePreset")(function* (
        wanted: DimPermissionPreset,
      ) {
        const session = threadState;
        if (session === null) return;
        if (appliedPreset === wanted && wanted !== "read-only") return;
        const current = yield* connection.request("session.permission.get", {
          sessionId: session.sessionId,
          branchId: DIM_BRANCH,
        });
        const version = recordNumber(current, "version");
        const policy = recordField(current, "policy");
        const preset = recordString(policy, "preset");
        if (preset === wanted) {
          appliedPreset = wanted;
          return;
        }
        if (version === undefined) {
          return yield* protocolError("Dim session.permission.get returned no version");
        }
        const toolNames = (field: string) =>
          (recordArray(policy, field) ?? []).filter(
            (entry): entry is string => typeof entry === "string",
          );
        yield* connection.request("session.permission.update", {
          sessionId: session.sessionId,
          branchId: DIM_BRANCH,
          expectedVersion: version,
          policy: {
            preset: wanted,
            allowedTools: toolNames("allowedTools"),
            disallowedTools: toolNames("disallowedTools"),
          },
        });
        appliedPreset = wanted;
      });

      const mcpServerConfig = (config: McpProviderSessionConfig) => ({
        type: "http" as const,
        url: config.endpoint,
        headers: { Authorization: config.authorizationHeader },
      });

      const bindMcp = Effect.fn("DimAdapter.bindMcp")(function* (
        threadId: ThreadId,
        sessionId: string,
        bindingId: string,
        config: McpProviderSessionConfig,
      ) {
        // Every request of the mount spends the same budget, including a conflict's detach.
        const remaining = Effect.fn("DimAdapter.mountRemaining")(function* () {
          const startedAt = mcpMountStartedAt;
          if (startedAt === null) return Duration.toMillis(DIM_MCP_MOUNT_BUDGET);
          const now = yield* Clock.currentTimeMillis;
          return Duration.toMillis(DIM_MCP_MOUNT_BUDGET) - Math.max(0, now - startedAt);
        });
        const attach = Effect.fn("DimAdapter.mountAttach")(function* (timeoutMs: number) {
          return yield* connection.request(
            "session.mcp_temporary.attach",
            { sessionId, bindingId, servers: { t3: mcpServerConfig(config) } },
            { timeout: Duration.millis(timeoutMs) },
          );
        });
        const firstRemaining = yield* remaining();
        if (firstRemaining <= 0) return "pending" as const;
        const attached = yield* attach(firstRemaining).pipe(
          // An earlier T3 session of this thread left the binding live with another credential.
          Effect.catchIf(
            (error) => isDimAppError(error, "mcp_binding_conflict"),
            () =>
              Effect.gen(function* () {
                const detachRemaining = yield* remaining();
                if (detachRemaining <= 0) {
                  return yield* new DimTransportError({ detail: "Dim mount budget spent" });
                }
                yield* connection.request(
                  "session.mcp_temporary.detach",
                  { sessionId, bindingId },
                  { timeout: Duration.millis(detachRemaining) },
                );
                const attachRemaining = yield* remaining();
                if (attachRemaining <= 0) {
                  return yield* new DimTransportError({ detail: "Dim mount budget spent" });
                }
                return yield* attach(attachRemaining);
              }),
          ),
          Effect.result,
        );
        if (attached._tag === "Success") return "attached" as const;
        // Dim may still finish an attach it never answered; a refusal will not finish on its own.
        return isDimTimeout(attached.failure) ? ("pending" as const) : ("failed" as const);
      });

      const startMcpRenew = Effect.fn("DimAdapter.startMcpRenew")(function* (
        threadId: ThreadId,
        sessionId: string,
        bindingId: string,
      ) {
        if (mcpRenew !== null) yield* Fiber.interrupt(mcpRenew);
        mcpRenew = yield* Effect.forever(
          Effect.gen(function* () {
            yield* Effect.sleep(DIM_MCP_LEASE_RENEW);
            const renewed = yield* connection
              .request("session.mcp_temporary.renew", { sessionId, bindingId })
              .pipe(Effect.result);
            // Dim drops a binding whose lease lapsed; bind it again under the same id.
            if (
              renewed._tag === "Failure" &&
              isDimAppError(renewed.failure, "mcp_binding_missing")
            ) {
              const current = yield* mcpSessions
                .read(threadId)
                .pipe(Effect.orElseSucceed(() => undefined));
              if (current === undefined) return;
              // Drop the old adoption before Dim can write the new binding's confirmation.
              mcpAdoptedFor = null;
              mcpUnconfirmedFor = null;
              mcpMountStartedAt = yield* Clock.currentTimeMillis;
              const rebound = yield* bindMcp(threadId, sessionId, bindingId, current);
              // A fresh binding reaches the timeline late; the next turn waits for it again.
              if (rebound === "failed") {
                mcpAttachedFor = null;
                mcpAuthorizationHeader = null;
                mcpMountStartedAt = null;
              } else {
                mcpAttachedFor = sessionId;
                mcpAuthorizationHeader = current.authorizationHeader;
              }
              mcpUnconfirmedFor = rebound === "pending" ? sessionId : null;
            }
          }),
        ).pipe(Effect.forkIn(scope));
      });

      const attachMcp = Effect.fn("DimAdapter.attachMcp")(function* (
        threadId: ThreadId,
        sessionId: string,
      ) {
        const config = yield* mcpSessions
          .read(threadId)
          .pipe(Effect.orElseSucceed(() => undefined));
        if (config === undefined) return false;
        const bindingId = dimMcpBindingId(threadId);
        mcpBindingId = bindingId;
        const startedAt = yield* Clock.currentTimeMillis;
        const unchanged =
          mcpAttachedFor === sessionId && mcpAuthorizationHeader === config.authorizationHeader;
        if (unchanged && mcpAdoptedFor === sessionId) return true;
        // An attach that never confirmed stays unconfirmed; the timeline event settles it.
        if (unchanged && mcpUnconfirmedFor === sessionId) return false;
        // Only a daemon that names each tool's server can say its mounting reached the timeline.
        const adopted =
          connection.hello.features?.includes("session.mcp.identity") === true
            ? yield* Deferred.make<void>()
            : null;
        // Install the wait before the attach can emit its config event.
        if (adopted !== null) mcpAdoptionWait = { sessionId, bindingId, adopted };
        if (!unchanged) {
          // A new binding has not reached the timeline until a config event says so.
          mcpAdoptedFor = null;
          mcpUnconfirmedFor = null;
          mcpMountStartedAt = startedAt;
          const bound = yield* bindMcp(threadId, sessionId, bindingId, config);
          if (bound === "failed") {
            mcpAttachedFor = null;
            mcpAuthorizationHeader = null;
            mcpMountStartedAt = null;
            if (mcpAdoptionWait?.adopted === adopted) mcpAdoptionWait = null;
            if (mcpRenew !== null) {
              yield* Fiber.interrupt(mcpRenew);
              mcpRenew = null;
            }
            return false;
          }
          mcpAttachedFor = sessionId;
          mcpAuthorizationHeader = config.authorizationHeader;
          yield* startMcpRenew(threadId, sessionId, bindingId);
          if (bound === "pending") {
            // The daemon never answered; only the renew loop may retry, so later turns do not pay
            // another attach timeout. A mount it still finishes shows up as a timeline event.
            if (mcpAdoptionWait?.adopted === adopted) mcpAdoptionWait = null;
            mcpUnconfirmedFor = sessionId;
            return false;
          }
        }
        // An older daemon settles nothing more; its successful attach is the whole answer.
        if (adopted === null) {
          mcpAdoptedFor = sessionId;
          return true;
        }
        const elapsedMs = Math.max(
          0,
          (yield* Clock.currentTimeMillis) - (mcpMountStartedAt ?? startedAt),
        );
        const remainingMs = Duration.toMillis(DIM_MCP_MOUNT_BUDGET) - elapsedMs;
        if (remainingMs <= 0) {
          mcpUnconfirmedFor = sessionId;
          return false;
        }
        const mounted = yield* Deferred.await(adopted).pipe(
          Effect.timeoutOption(Duration.millis(remainingMs)),
          Effect.map(Option.isSome),
          Effect.ensuring(
            Effect.sync(() => {
              if (mcpAdoptionWait?.adopted === adopted) mcpAdoptionWait = null;
            }),
          ),
        );
        if (mounted) {
          mcpAdoptedFor = sessionId;
          mcpUnconfirmedFor = null;
        } else {
          mcpUnconfirmedFor = sessionId;
        }
        return mounted;
      });

      const detachMcp = Effect.gen(function* () {
        if (mcpRenew !== null) {
          yield* Fiber.interrupt(mcpRenew);
          mcpRenew = null;
        }
        mcpAdoptedFor = null;
        mcpUnconfirmedFor = null;
        mcpMountStartedAt = null;
        mcpAdoptionWait = null;
        if (mcpBindingId === null || mcpAttachedFor === null) return;
        yield* connection
          .request("session.mcp_temporary.detach", {
            sessionId: mcpAttachedFor,
            bindingId: mcpBindingId,
          })
          .pipe(Effect.ignore);
        mcpAttachedFor = null;
        mcpAuthorizationHeader = null;
      });

      const reconcileSessionInstructions = Effect.fn("DimAdapter.reconcileSessionInstructions")(
        function* (
          threadId: ThreadId,
          sessionId: string,
          runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy,
          mounted: boolean,
        ) {
          if (
            connection.hello.features?.includes("session.host_config.update.instructions") !== true
          ) {
            return;
          }
          // Someone else's text stays theirs for this connection; no read, no write.
          if (instructionsKnown?.sessionId === sessionId && instructionsKnown.text === null) return;
          const mcp = mounted
            ? yield* mcpSessions.read(threadId).pipe(Effect.orElseSucceed(() => undefined))
            : undefined;
          const agentFeedback =
            mcp === undefined
              ? ("off" as const)
              : yield* host.settings.get.pipe(
                  Effect.map((settings) => settings.agentFeedback.mode),
                  Effect.orElseSucceed(() => "off" as const),
                );
          const wanted = dimSessionInstructions({ runtimePolicy, agentFeedback, mcp });
          // Turns that change nothing send no config request at all.
          if (instructionsKnown?.sessionId === sessionId && instructionsKnown.text === wanted) {
            return;
          }
          // A read that timed out or failed is not retried until the sections themselves change.
          if (instructionsTried?.sessionId === sessionId && instructionsTried.wanted === wanted) {
            return;
          }
          instructionsTried = { sessionId, wanted };
          const current = yield* connection.request("session.host_config.get", { sessionId });
          const version = recordNumber(current, "version");
          const currentAppend = recordString(current, "appendSystemPrompt") ?? "";
          // Another client's text, an imported session, or one made before T3 stamped its own.
          if (version === undefined || dimInstructionsWrittenByT3(currentAppend) === undefined) {
            instructionsKnown = { sessionId, text: null };
            return;
          }
          if (currentAppend !== wanted) {
            yield* connection.request("session.host_config.update", {
              sessionId,
              expectedVersion: version,
              appendSystemPrompt: wanted,
              previousAppendSystemPrompt: currentAppend,
            });
          }
          instructionsKnown = { sessionId, text: wanted };
        },
      );

      yield* Effect.addFinalizer(() =>
        Effect.gen(function* () {
          closed = true;
          if (mcpRenew !== null) yield* Fiber.interrupt(mcpRenew);
          const turn = activeTurn;
          // The daemon outlives T3, so a T3-owned running turn must not keep going unseen.
          const runningSessionId =
            turn !== null && turn.dimTurnId !== null
              ? threadState?.sessionId
              : pendingWake?.running === true
                ? pendingWake.sessionId
                : undefined;
          if (runningSessionId !== undefined) {
            yield* connection
              .request(
                "session.stop",
                {
                  sessionId: runningSessionId,
                  branchId: DIM_BRANCH,
                  reason: "T3 closed the session",
                },
                { timeout: Duration.millis(1_000) },
              )
              .pipe(Effect.ignore);
          }
          yield* detachMcp.pipe(Effect.timeoutOption(Duration.millis(1_000)), Effect.ignore);
        }),
      );

      /**
       * The session's enabled, user-invocable Skill names. Read for every message that mentions
       * one, so a Skill enabled while the thread is open still resolves. A failed read rewrites
       * nothing: a `$word` that never named a Skill must stay the operator's prose.
       */
      const userInvocableSkills = Effect.fn("DimAdapter.userInvocableSkills")(function* () {
        const session = threadState;
        if (session === null) return null;
        const reply = yield* connection
          .request(
            "session.skills",
            { sessionId: session.sessionId, branchId: DIM_BRANCH },
            { timeout: DIM_SKILLS_TIMEOUT },
          )
          .pipe(Effect.orElseSucceed(() => undefined));
        if (!isRecord(reply)) return null;
        const names = new Set<string>();
        for (const entry of recordArray(reply, "skills") ?? []) {
          if (!isRecord(entry) || recordField(entry, "userInvocable") !== true) continue;
          const name = recordString(entry, "name");
          if (name !== undefined) names.add(name);
        }
        return names;
      });

      const skillAwareText = Effect.fn("DimAdapter.skillAwareText")(function* (text: string) {
        if (!hasDimSkillMention(text)) return text;
        const names = yield* userInvocableSkills();
        return names === null ? text : dimSkillMentionText(text, names);
      });

      const probeSessionMethods = Effect.fn("DimAdapter.probeSessionMethods")(function* (
        sessionId: string,
        timeout?: Duration.Input,
      ) {
        if (sessionMethods?.sessionId === sessionId) return sessionMethods.names;
        const reply = yield* connection
          .request(
            "session.methods",
            { sessionId },
            timeout === undefined ? undefined : { timeout },
          )
          .pipe(Effect.orElseSucceed(() => undefined));
        if (reply === undefined) return null;
        const names = new Set(
          (recordArray(reply, "methods") ?? []).flatMap((entry) => {
            const name = recordString(entry, "name");
            return name === undefined ? [] : [name];
          }),
        );
        sessionMethods = { sessionId, names };
        return names;
      });

      /** Dim's own clients offer a session grant only for approvals it proved to target this machine. */
      const sessionGrantOffered = Effect.fn("DimAdapter.sessionGrantOffered")(function* (
        sessionId: string,
        env: string | undefined,
      ) {
        if (grantScopeRefused) return false;
        // The card is waiting on this probe, so it never holds it for the default request timeout.
        const methods = yield* probeSessionMethods(sessionId, DIM_APPROVAL_METHODS_TIMEOUT);
        if (methods === null || !methods.has("session.grants.add")) return false;
        const environmentsSupported =
          (connection.hello.features ?? []).includes("session.create.envs") ||
          methods.has("session.env.get");
        return env === "local" || (env === undefined && !environmentsSupported);
      });

      const modelFromAttach = (reply: unknown): string | null => {
        const model = recordField(reply, "model");
        const providerId = recordString(model, "providerId");
        const modelId = recordString(model, "modelId");
        return providerId === undefined || modelId === undefined
          ? null
          : `${providerId}/${modelId}`;
      };

      const registerThread = Effect.fn("DimAdapter.registerThread")(function* (
        threadInput: ProviderAdapter.ProviderAdapterEnsureThreadInput,
      ) {
        if (activeTurn !== null) {
          return yield* protocolError("Cannot register a Dim thread while a turn is active");
        }
        // A new registration is a fresh chance for a sync whose last read went silent.
        instructionsTried = null;
        const existing = threadInput.forceNewNativeThread
          ? undefined
          : threadInput.existingProviderThread;
        const resumeId = existing?.nativeThreadRef?.nativeId ?? null;
        const importId = resumeId === null ? (pendingImport ?? null) : null;
        const wantedSessionId = resumeId ?? importId;
        if (wantedSessionId !== null) {
          lastRuntimePolicy = threadInput.runtimePolicy;
          if (threadState?.sessionId === wantedSessionId) {
            threadState.providerThread = {
              ...threadState.providerThread,
              providerSessionId: input.providerSessionId,
            };
            yield* ensurePreset(dimPreset(threadInput.runtimePolicy));
            // A permission change rotates the credential and the sections it allows, mid-thread.
            const mounted = yield* attachMcp(threadInput.threadId, wantedSessionId).pipe(
              Effect.orElseSucceed(() => false),
            );
            yield* reconcileSessionInstructions(
              threadInput.threadId,
              wantedSessionId,
              threadInput.runtimePolicy,
              mounted,
            ).pipe(Effect.timeoutOption(DIM_INSTRUCTIONS_TIMEOUT), Effect.ignore);
            yield* restorePendingQuestions(wantedSessionId);
            return threadState.providerThread;
          }
          const attached = yield* connection.request("session.attach", {
            sessionId: wantedSessionId,
          });
          // The session may already run another model (say, renamed in Dim's own UI).
          appliedModel = modelFromAttach(attached);
          appliedEffort = null;
          appliedPreset = null;
          appliedTitle = recordString(attached, "title") ?? null;
          const cwd = sessionEntity.cwd;
          const createdAt = yield* DateTime.now;
          const providerThread: OrchestrationV2ProviderThread = {
            ...(existing ?? {
              id: idAllocator.derive.providerThread({
                driver: DIM_PROVIDER,
                providerInstanceId: options.instanceId,
                nativeThreadId: wantedSessionId,
              }),
              driver: DIM_PROVIDER,
              providerInstanceId: options.instanceId,
              providerSessionId: input.providerSessionId,
              appThreadId: threadInput.threadId,
              ownerNodeId: null,
              nativeThreadRef: null,
              nativeConversationHeadRef: null,
              status: "idle",
              firstRunOrdinal: null,
              lastRunOrdinal: null,
              handoffIds: [],
              forkedFrom: null,
              pendingBackgroundTasks: [],
              createdAt,
              updatedAt: createdAt,
            }),
            providerSessionId: input.providerSessionId,
            nativeThreadRef: {
              driver: DIM_PROVIDER,
              nativeId: wantedSessionId,
              strength: "strong",
            },
            status: "idle",
            updatedAt: createdAt,
          };
          pendingImport = null;
          threadState = { sessionId: wantedSessionId, cwd, providerThread };
          if (dimPreset(threadInput.runtimePolicy) === "read-only") {
            yield* ensurePreset("read-only");
          }
          yield* emit({
            type: "provider_thread.updated",
            driver: DIM_PROVIDER,
            providerThread,
          });
          yield* updateSession("ready");
          const mounted = yield* attachMcp(threadInput.threadId, wantedSessionId).pipe(
            Effect.orElseSucceed(() => false),
          );
          yield* reconcileSessionInstructions(
            threadInput.threadId,
            wantedSessionId,
            threadInput.runtimePolicy,
            mounted,
          ).pipe(Effect.timeoutOption(DIM_INSTRUCTIONS_TIMEOUT), Effect.ignore);
          yield* restorePendingQuestions(wantedSessionId);
          return providerThread;
        }

        const wanted = dimSelection(threadInput.modelSelection);
        lastRuntimePolicy = threadInput.runtimePolicy;
        const baselineInstructions = dimSessionInstructions({
          runtimePolicy: threadInput.runtimePolicy,
          agentFeedback: "off",
          mcp: undefined,
        });
        const created = yield* decodeCreate(
          yield* connection.request("session.create", {
            cwd: sessionEntity.cwd,
            ...(wanted.model === null ? {} : { model: wanted.model }),
            ...(wanted.effort === null
              ? {}
              : { modelPreferences: { reasoningEffort: wanted.effort } }),
            permissionPolicy: {
              preset: dimPreset(threadInput.runtimePolicy),
              allowedTools: [],
              disallowedTools: [],
            },
            interactive: true,
            origin: "client",
            appendSystemPrompt: baselineInstructions,
          }),
        );
        yield* connection.request("session.attach", { sessionId: created.sessionId });
        // The daemon stored exactly this at version 0; only a change needs a config request.
        instructionsKnown = { sessionId: created.sessionId, text: baselineInstructions };
        const createdAt = yield* DateTime.now;
        const providerThread: OrchestrationV2ProviderThread =
          existing !== undefined
            ? {
                ...existing,
                providerSessionId: input.providerSessionId,
                nativeThreadRef: {
                  driver: DIM_PROVIDER,
                  nativeId: created.sessionId,
                  strength: "strong",
                },
                status: "idle",
                updatedAt: createdAt,
              }
            : {
                id: idAllocator.derive.providerThread({
                  driver: DIM_PROVIDER,
                  providerInstanceId: options.instanceId,
                  nativeThreadId: created.sessionId,
                }),
                driver: DIM_PROVIDER,
                providerInstanceId: options.instanceId,
                providerSessionId: input.providerSessionId,
                appThreadId: threadInput.threadId,
                ownerNodeId: null,
                nativeThreadRef: {
                  driver: DIM_PROVIDER,
                  nativeId: created.sessionId,
                  strength: "strong",
                },
                nativeConversationHeadRef: null,
                status: "idle",
                firstRunOrdinal: null,
                lastRunOrdinal: null,
                handoffIds: [],
                forkedFrom: null,
                pendingBackgroundTasks: [],
                createdAt,
                updatedAt: createdAt,
              };
        threadState = { sessionId: created.sessionId, cwd: sessionEntity.cwd, providerThread };
        appliedModel =
          wanted.model === null ? null : `${wanted.model.provider}/${wanted.model.modelId}`;
        appliedEffort = wanted.effort;
        appliedPreset = dimPreset(threadInput.runtimePolicy);
        yield* emit({ type: "provider_thread.updated", driver: DIM_PROVIDER, providerThread });
        yield* updateSession("ready");
        const mounted = yield* attachMcp(threadInput.threadId, created.sessionId).pipe(
          Effect.orElseSucceed(() => false),
        );
        yield* reconcileSessionInstructions(
          threadInput.threadId,
          created.sessionId,
          threadInput.runtimePolicy,
          mounted,
        ).pipe(Effect.timeoutOption(DIM_INSTRUCTIONS_TIMEOUT), Effect.ignore);
        return providerThread;
      });

      const ensureThread = (
        threadInput: ProviderAdapter.ProviderAdapterEnsureThreadInput,
      ): Effect.Effect<OrchestrationV2ProviderThread, ProviderAdapter.ProviderAdapterError> =>
        registerThread(threadInput).pipe(
          Effect.mapError((cause) =>
            isProviderAdapterProtocolError(cause)
              ? cause
              : new ProviderAdapter.ProviderAdapterEnsureThreadError({
                  driver: DIM_PROVIDER,
                  threadId: threadInput.threadId,
                  cause,
                }),
          ),
        );

      const installTurn: (
        turnInput: ProviderAdapter.ProviderAdapterTurnInput,
        session: ThreadState,
        compact: boolean,
      ) => Effect.Effect<ActiveDimTurn> = Effect.fn("DimAdapter.installTurn")(function* (
        turnInput: ProviderAdapter.ProviderAdapterTurnInput,
        session: ThreadState,
        compact: boolean,
      ) {
        const submissionId = yield* randomUuidV4;
        const startedAt = yield* DateTime.now;
        const syntheticNativeTurnId = `${session.providerThread.id}:attempt:${turnInput.attemptId}`;
        const providerTurn: OrchestrationV2ProviderTurn = {
          id: idAllocator.derive.providerTurn({
            driver: DIM_PROVIDER,
            nativeTurnId: syntheticNativeTurnId,
          }),
          providerThreadId: turnInput.providerThread.id,
          nodeId: turnInput.rootNodeId,
          runAttemptId: turnInput.attemptId,
          nativeTurnRef: {
            driver: DIM_PROVIDER,
            nativeId: syntheticNativeTurnId,
            strength: "weak",
          },
          nativeThreadRef: {
            driver: DIM_PROVIDER,
            nativeId: session.sessionId,
            strength: "strong",
          },
          ordinal: turnInput.providerTurnOrdinal,
          status: "running",
          startedAt,
          completedAt: null,
        };
        const turn: ActiveDimTurn = {
          turnInput,
          providerTurn,
          dimTurnId: null,
          startedAt,
          submissionId,
          inputEventId: null,
          startApplied: false,
          compact,
          pendingStopReason: null,
          stopSent: false,
          itemOrdinals: new Map(),
          nextOrdinal: turnInput.providerTurnOrdinal * 100 + 1,
          textByRequest: new Map(),
          thinkingByRequest: new Map(),
          progressByRequest: new Map(),
          toolItems: new Map(),
          childCallNames: new Map(),
          steers: new Map(),
          lastFailure: null,
        };
        activeTurn = turn;
        yield* emit({
          type: "provider_turn.updated",
          driver: DIM_PROVIDER,
          threadId: turnInput.threadId,
          providerTurn,
        });
        if (threadState !== null) {
          threadState.providerThread = {
            ...threadState.providerThread,
            status: "active",
            firstRunOrdinal: threadState.providerThread.firstRunOrdinal ?? turnInput.runOrdinal,
            lastRunOrdinal: turnInput.runOrdinal,
            updatedAt: startedAt,
          };
          yield* emit({
            type: "provider_thread.updated",
            driver: DIM_PROVIDER,
            providerThread: threadState.providerThread,
          });
        }
        yield* updateSession("running");
        return turn;
      });

      const readHistory = Effect.fn("DimAdapter.readHistory")(function* (sessionId: string) {
        const collected: Array<DimSessionEvent["event"]> = [];
        let after: number | undefined;
        for (let page = 0; page < 100; page += 1) {
          const answer = yield* decodeHistory(
            yield* connection.request("session.history", {
              sessionId,
              branchId: DIM_BRANCH,
              limit: 256,
              ...(after === undefined ? {} : { after }),
            }),
          );
          collected.push(...answer.events);
          if (answer.done || answer.nextAfter === after) break;
          after = answer.nextAfter;
        }
        return collected;
      });

      /** Shows a turn Dim started on its own as this run; Dim already runs it, so nothing is submitted. */
      const adoptWake = Effect.fn("DimAdapter.adoptWake")(function* (
        turnInput: ProviderAdapter.ProviderAdapterTurnInput,
        session: ThreadState,
      ) {
        if (activeTurn !== null) {
          return yield* protocolError("Dim provider thread already has an active turn");
        }
        // A fork or rollback moved the thread to another session, where the held turn never ends.
        if (pendingWake !== null && pendingWake.sessionId !== session.sessionId) {
          yield* dropWakeQuietly(pendingWake, "T3 moved to another session");
        }
        const wake = pendingWake;
        pendingWake = null;
        const turn = yield* installTurn(turnInput, session, false);
        // A Stop or a closed session dropped the turn this run was to show.
        if (wake === null) {
          yield* finalizeTurn({ status: "cancelled", reason: null });
          return;
        }
        turn.startApplied = true;
        for (const event of wake.events) yield* handleEvent(event);
      });

      const runtime: ProviderAdapter.ProviderAdapterSessionRuntime = {
        instanceId: options.instanceId,
        driver: DIM_PROVIDER,
        providerSessionId: input.providerSessionId,
        get providerSession() {
          return sessionEntity;
        },
        events: Stream.fromQueue(events),
        canResumeAfterRestart: true,
        hasPendingBackgroundWork: Effect.sync(
          () => backgroundTasks.size > 0 || pendingWake !== null,
        ),
        stopTask: Effect.fn("DimAdapter.stopTask")(function* (taskInput: {
          readonly providerThread: OrchestrationV2ProviderThread;
          readonly taskId: string;
        }) {
          const session = threadState;
          if (session === null || session.providerThread.id !== taskInput.providerThread.id) {
            return yield* protocolError("Dim has no such background task");
          }
          yield* connection
            .request("session.exec.stop", {
              sessionId: session.sessionId,
              branchId: DIM_BRANCH,
              taskId: taskInput.taskId,
            })
            .pipe(
              Effect.mapError((cause) =>
                protocolError(
                  `Dim did not stop background task ${taskInput.taskId}: ${cause.message}`,
                ),
              ),
            );
        }),
        getModelContextWindow: (selection) => {
          if (parseDimModelSlug(selection.model) === null) return undefined;
          return Ref.getUnsafe(contextWindows).get(selection.model);
        },
        ensureThread,
        resumeThread: (threadInput) =>
          registerThread({
            threadId:
              threadInput.threadId ?? threadInput.providerThread.appThreadId ?? input.threadId,
            modelSelection: threadInput.modelSelection ?? input.modelSelection,
            runtimePolicy: threadInput.runtimePolicy ?? input.runtimePolicy,
            existingProviderThread: threadInput.providerThread,
          }).pipe(
            Effect.mapError(
              (cause) =>
                new ProviderAdapter.ProviderAdapterResumeThreadError({
                  driver: DIM_PROVIDER,
                  providerSessionId: input.providerSessionId,
                  providerThreadId: threadInput.providerThread.id,
                  cause,
                }),
            ),
          ),
        compactThread: Effect.fn("DimAdapter.compactThread")(function* (
          turnInput: ProviderAdapter.ProviderAdapterTurnInput,
        ) {
          const session = threadState;
          if (session === null) {
            return yield* protocolError("Dim session has no registered thread");
          }
          if (activeTurn !== null) {
            return yield* protocolError("Dim provider thread already has an active turn");
          }
          if (turnInput.providerThread.id !== session.providerThread.id) {
            return yield* protocolError("Dim turn requested for a different thread");
          }
          const known = yield* probeSessionMethods(session.sessionId);
          if (known !== null && !known.has("session.context.compact")) {
            return yield* protocolError("Dim does not support context compaction");
          }
          const turn = yield* installTurn(turnInput, session, true);
          yield* emitCompactionItem(turn, "running");
          const result = yield* connection
            .request("session.context.compact", {
              sessionId: session.sessionId,
              branchId: DIM_BRANCH,
            })
            .pipe(Effect.result);
          // The context/compaction event may have settled the turn already.
          if (activeTurn === null) return;
          if (result._tag === "Failure") {
            const detail = result.failure.detail;
            turn.lastFailure = dimProviderFailure({ error: detail });
            yield* emitCompactionItem(turn, "failed");
            yield* finalizeTurn({ status: "failed", reason: detail });
            return;
          }
          yield* emitCompactionItem(turn, "completed");
          yield* finalizeTurn({ status: "completed", reason: null });
        }),
        startTurn: Effect.fn("DimAdapter.startTurn")(function* (
          turnInput: ProviderAdapter.ProviderAdapterTurnInput,
        ) {
          const session = threadState;
          if (session === null) {
            return yield* protocolError("Dim session has no registered thread");
          }
          if (activeTurn !== null) {
            return yield* protocolError("Dim provider thread already has an active turn");
          }
          if (turnInput.providerThread.id !== session.providerThread.id) {
            return yield* protocolError("Dim turn requested for a different thread");
          }
          if (
            turnInput.message.createdBy === "agent" &&
            turnInput.message.creationSource === "provider"
          ) {
            return yield* eventPermit
              .withPermits(1)(adoptWake(turnInput, session))
              .pipe(
                Effect.mapError(
                  (cause) =>
                    new ProviderAdapter.ProviderAdapterTurnStartError({
                      driver: DIM_PROVIDER,
                      threadId: turnInput.threadId,
                      providerThreadId: turnInput.providerThread.id,
                      runId: turnInput.runId,
                      cause,
                    }),
                ),
              );
          }
          const text = yield* providerMessageTextWithAttachmentPaths({
            text: yield* skillAwareText(turnInput.message.text),
            attachments: turnInput.message.attachments,
            resolveAttachmentPath: host.resolveAttachmentPath,
            resolveExtractedTextPath: host.resolveExtractedTextPath,
          });
          if (text.trim() === "") {
            return yield* protocolError("Dim cannot submit an empty message");
          }
          const content = yield* userContent(text, turnInput.message.attachments);
          const turnError = (cause: unknown) =>
            new ProviderAdapter.ProviderAdapterTurnStartError({
              driver: DIM_PROVIDER,
              threadId: turnInput.threadId,
              providerThreadId: turnInput.providerThread.id,
              runId: turnInput.runId,
              cause,
            });
          // A wider stored preset must be narrowed before this turn's first tool call.
          yield* ensurePreset(dimPreset(turnInput.runtimePolicy)).pipe(Effect.mapError(turnError));
          yield* applySelection(turnInput.modelSelection).pipe(Effect.mapError(turnError));
          // A live session can outlive the credential and permissions it was bound with, and an
          // attach can return before the tools reach the model's view; settle both first.
          const mounted = yield* attachMcp(turnInput.threadId, session.sessionId).pipe(
            Effect.orElseSucceed(() => false),
          );
          yield* reconcileSessionInstructions(
            turnInput.threadId,
            session.sessionId,
            turnInput.runtimePolicy,
            mounted,
          ).pipe(Effect.timeoutOption(DIM_INSTRUCTIONS_TIMEOUT), Effect.ignore);
          // This turn would queue behind a held wake that its run could then never show.
          if (pendingWake !== null) yield* dropWakeQuietly(pendingWake, "T3 started another turn");
          const turn = yield* installTurn(turnInput, session, false);
          const submitted = yield* connection
            .request("session.submit", {
              sessionId: session.sessionId,
              branchId: DIM_BRANCH,
              submissionId: turn.submissionId,
              user: { content },
              mode: "queue",
            })
            .pipe(Effect.result);
          if (submitted._tag === "Failure") {
            activeTurn = null;
            const failedAt = yield* DateTime.now;
            yield* emit({
              type: "provider_turn.updated",
              driver: DIM_PROVIDER,
              threadId: turnInput.threadId,
              providerTurn: { ...turn.providerTurn, status: "failed", completedAt: failedAt },
            });
            if (threadState !== null) {
              threadState.providerThread = {
                ...threadState.providerThread,
                status: "idle",
                updatedAt: failedAt,
              };
              yield* emit({
                type: "provider_thread.updated",
                driver: DIM_PROVIDER,
                providerThread: threadState.providerThread,
              });
            }
            yield* updateSession("ready");
            return yield* turnError(submitted.failure);
          }
          const reply = submitted.success;
          const replyEvent = isRecord(reply) && isRecord(reply["event"]) ? reply["event"] : null;
          const eventId = recordString(replyEvent, "id");
          if (eventId !== undefined) {
            rememberEvent(eventId);
            turn.inputEventId = eventId;
          }
        }),
        steerTurn: Effect.fn("DimAdapter.steerTurn")(function* (
          steerInput: ProviderAdapter.ProviderAdapterSteerInput,
        ) {
          const turn = activeTurn;
          const session = threadState;
          if (
            turn === null ||
            session === null ||
            turn.providerTurn.id !== steerInput.providerTurnId
          ) {
            return yield* protocolError("Dim turn is not active");
          }
          const submissionId = yield* randomUuidV4;
          turn.steers.set(submissionId, {
            messageId: steerInput.message.messageId,
            inputEventId: null,
            done: false,
          });
          yield* emit({
            type: "steer.updated",
            driver: DIM_PROVIDER,
            threadId: steerInput.threadId,
            runId: steerInput.runId,
            messageId: steerInput.message.messageId,
            status: "pending",
          });
          const text = yield* providerMessageTextWithAttachmentPaths({
            text: yield* skillAwareText(steerInput.message.text),
            attachments: steerInput.message.attachments,
            resolveAttachmentPath: host.resolveAttachmentPath,
            resolveExtractedTextPath: host.resolveExtractedTextPath,
          });
          const content = yield* userContent(text, steerInput.message.attachments);
          yield* connection
            .request(
              "session.submit",
              {
                sessionId: session.sessionId,
                branchId: DIM_BRANCH,
                submissionId,
                user: { content },
                mode: "steer",
              },
              { timeout: DIM_STEER_TIMEOUT },
            )
            .pipe(
              Effect.tap((reply) =>
                Effect.sync(() => {
                  const replyEvent =
                    isRecord(reply) && isRecord(reply["event"]) ? reply["event"] : null;
                  const eventId = recordString(replyEvent, "id");
                  const steer = turn.steers.get(submissionId);
                  if (eventId !== undefined && steer !== undefined) {
                    rememberEvent(eventId);
                    steer.inputEventId = eventId;
                  }
                }),
              ),
              Effect.mapError(
                (cause) =>
                  new ProviderAdapter.ProviderAdapterSteerRunError({
                    driver: DIM_PROVIDER,
                    providerThreadId: steerInput.providerThread.id,
                    providerTurnId: steerInput.providerTurnId,
                    cause,
                  }),
              ),
            );
        }),
        interruptTurn: Effect.fn("DimAdapter.interruptTurn")(function* (
          interruptInput: ProviderAdapter.ProviderAdapterInterruptInput,
        ) {
          const reason = "User requested stop";
          const failed = (cause: unknown) =>
            new ProviderAdapter.ProviderAdapterInterruptError({
              driver: DIM_PROVIDER,
              providerThreadId: interruptInput.providerThread.id,
              providerTurnId: interruptInput.providerTurnId,
              cause,
            });
          // A user Stop ends the agent's background work too; an interrupt for a steer keeps it.
          const stopsWork = interruptInput.requestRuntimeRestart === true;
          const turn = activeTurn;
          if (turn === null && stopsWork) {
            if (pendingWake !== null) {
              yield* dropWake(pendingWake, reason).pipe(Effect.mapError(failed));
            }
            yield* stopBackgroundTasks();
            return;
          }
          if (turn === null || turn.providerTurn.id !== interruptInput.providerTurnId) {
            return yield* protocolError("Dim turn is not active");
          }
          if (turn.dimTurnId === null) {
            turn.pendingStopReason = reason;
          } else {
            yield* sendStop(turn, reason).pipe(Effect.mapError(failed));
          }
          if (stopsWork) yield* stopBackgroundTasks();
        }),
        respondToRuntimeRequest: Effect.fn("DimAdapter.respondToRuntimeRequest")(function* (
          requestInput: ProviderAdapter.ProviderAdapterRuntimeRequestResponseInput,
        ) {
          const question = pendingQuestions.get(String(requestInput.requestId));
          if (question !== undefined) {
            const session = threadState;
            if (session === null) {
              return yield* protocolError("Dim session is not attached");
            }
            const decisionDeclines =
              requestInput.decision === "decline" || requestInput.decision === "cancel";
            const providedAnswers = requestInput.answers;
            const answers =
              decisionDeclines || providedAnswers === undefined
                ? null
                : dimQuestionAnswers(question.questions, providedAnswers);
            if (!decisionDeclines && providedAnswers !== undefined && answers === null) {
              return yield* protocolError("Dim cannot use these answers for its questions");
            }
            yield* connection
              .request("session.question.respond", {
                sessionId: session.sessionId,
                branchId: DIM_BRANCH,
                requestId: question.dimRequestId,
                callId: question.callId,
                ...(answers === null ? { declined: true } : { answers }),
              })
              .pipe(
                Effect.mapError(
                  (cause) =>
                    new ProviderAdapter.ProviderAdapterRuntimeRequestResponseError({
                      driver: DIM_PROVIDER,
                      requestId: requestInput.requestId,
                      cause,
                    }),
                ),
              );
            pendingQuestions.delete(String(question.requestId));
            yield* settleQuestion(
              question,
              requestInput.decision === "cancel" ? "cancelled" : "resolved",
              {
                ...(requestInput.decision === undefined ? {} : { decision: requestInput.decision }),
                ...(providedAnswers === undefined ? {} : { answers: providedAnswers }),
              },
            );
            return;
          }
          const approval = [...pendingApprovals.values()].find(
            (entry) => entry.requestId === requestInput.requestId,
          );
          if (approval === undefined) {
            return yield* protocolError("No pending Dim approval for this request");
          }
          const session = threadState;
          if (session === null) {
            return yield* protocolError("Dim session is not attached");
          }
          const asked = requestInput.decision;
          const allows =
            asked === "accept" || asked === "acceptForSession" || asked === "acceptAlways";
          // Only the explicit session option may grant a session; acceptAlways is a one-time allow.
          const asksSession = asked === "acceptForSession";
          const asksLonger = asksSession || asked === "acceptAlways";
          const failResponse = (cause: unknown) =>
            new ProviderAdapter.ProviderAdapterRuntimeRequestResponseError({
              driver: DIM_PROVIDER,
              requestId: requestInput.requestId,
              cause,
            });
          const send = (answer: DimApprovalAnswer) =>
            connection
              .request("approval.respond", {
                sessionId: session.sessionId,
                branchId: DIM_BRANCH,
                requestId: approval.nativeRequestId,
                decision: answer.decision,
                ...(answer.grantScope === null ? {} : { grantScope: answer.grantScope }),
              })
              .pipe(Effect.result);
          const settle = Effect.fn("DimAdapter.settleApprovalAnswer")(function* (
            decision: ProviderApprovalDecision | undefined,
            status: "resolved" | "cancelled" = "resolved",
          ) {
            pendingApprovals.delete(approval.nativeRequestId);
            yield* settleApproval(approval, status, {
              ...(decision === undefined ? {} : { decision }),
              ...(requestInput.feedback === undefined ? {} : { feedback: requestInput.feedback }),
            });
          });
          /** The answer Dim accepted for this approval, whether or not T3 got its reply. */
          const receipt = () => connection.approvalResolved(approval.nativeRequestId);

          // The mode may have changed since the card was built; a write grant still needs a mode
          // that can use it.
          const writeBlocked =
            approval.resourceWriteBlocked ||
            (approval.resourceAccess?.mode === "write" && appliedPreset === "read-only");
          const settledDecision = (answer: DimApprovalAnswer): ProviderApprovalDecision => {
            if (answer.decision === "deny") {
              const userDeclined = asked === "decline" || asked === "cancel";
              return userDeclined ? (asked ?? "decline") : "decline";
            }
            return answer.grantScope === "session" ? "acceptForSession" : "accept";
          };
          // Only a reply from Dim proves what happened; a notice saying otherwise must wait for it.
          const explainConfirmed = Effect.fn("DimAdapter.explainApprovalAnswer")(function* (
            answer: DimApprovalAnswer,
          ) {
            if (!allows) return;
            if (answer.decision === "allow") {
              if (approval.refusal !== null) {
                yield* emitApprovalNotice(
                  approval,
                  `Dim refused the session-wide grant (${approval.refusal.reason}), so this request was allowed once instead.`,
                );
                return;
              }
              if (answer.grantScope === null && asksLonger) {
                yield* emitApprovalNotice(
                  approval,
                  asked === "acceptAlways"
                    ? 'Only "Allow for this session" grants Dim a session, so this request was allowed once.'
                    : "Dim has no session-wide grant for this approval, so it was allowed once only.",
                );
              }
              return;
            }
            if (approval.resourceAccess === null) return;
            if (approval.refusal !== null) {
              yield* emitApprovalNotice(
                approval,
                `Dim refused to save the session grant (${approval.refusal.reason}), and this request can't be allowed once. Access was denied.`,
              );
              return;
            }
            yield* emitApprovalNotice(
              approval,
              writeBlocked
                ? "This session is in Supervised (read-only) mode, so write access can't be granted. Switch to Auto-accept edits or Full access and ask again."
                : 'This request can\'t be allowed once, so nothing was granted. Choose "Allow for this session" (in the "…" menu on desktop and web) and ask again.',
            );
          });
          /** No reply from Dim: never claim the answer did or did not land. */
          const explainUnconfirmed = Effect.fn("DimAdapter.explainApprovalUnconfirmed")(function* (
            answer: DimApprovalAnswer,
          ) {
            if (!allows) return;
            const prefix =
              approval.refusal === null
                ? ""
                : `Dim refused the session grant (${approval.refusal.reason}). `;
            const sessionNote =
              answer.grantScope === "session" || approval.refusal !== null
                ? " If it saved a session grant, that grant may already be open."
                : "";
            yield* emitApprovalNotice(
              approval,
              `${prefix}T3 couldn't confirm your answer with Dim; it may already have taken effect.${sessionNote}`,
            );
          });

          approval.answer ??= !allows
            ? { decision: "deny", grantScope: null }
            : approval.resourceAccess !== null
              ? // A resource request has no one-time form: only an explicit session choice allows it.
                asksSession && !writeBlocked
                ? { decision: "allow", grantScope: "session" }
                : { decision: "deny", grantScope: null }
              : approval.sessionGrant && asksSession
                ? { decision: "allow", grantScope: "session" }
                : { decision: "allow", grantScope: null };
          let answer = approval.answer;

          // Dim already took an answer for this request. A second one would be rejected; a deny is
          // settled, while an allow may have taken effect without a reply to prove it.
          const accepted = receipt();
          if (accepted !== undefined) {
            const declined = accepted === "deny" && asked !== "cancel";
            yield* settle(declined ? "decline" : undefined, declined ? "resolved" : "cancelled");
            if (accepted === "allow") yield* explainUnconfirmed(answer);
            return;
          }

          const outcome = yield* send(answer);
          if (Result.isSuccess(outcome)) {
            yield* settle(settledDecision(answer), asked === "cancel" ? "cancelled" : "resolved");
            yield* explainConfirmed(answer);
            return;
          }
          if (dimDecisionCancelled(outcome.failure)) {
            yield* settle(undefined, "cancelled");
            return;
          }
          if (dimDecisionSettled(outcome.failure)) {
            yield* settle(undefined, "cancelled");
            yield* explainUnconfirmed(answer);
            return;
          }

          const refusal =
            answer.grantScope === "session" && isDimRpcError(outcome.failure)
              ? dimGrantScopeRefusal(outcome.failure)
              : null;
          if (refusal === null) {
            return yield* failResponse(outcome.failure);
          }
          if (receipt() !== undefined) {
            yield* settle(undefined, "cancelled");
            yield* emitApprovalNotice(
              approval,
              refusal.unsupported
                ? "This Dim version doesn't accept session grants, so nothing was confirmed."
                : `Dim could not save the session grant (${refusal.reason}), so nothing was allowed.`,
            );
            return;
          }

          approval.refusal = refusal;
          if (refusal.unsupported) grantScopeRefused = true;
          answer =
            approval.resourceAccess !== null
              ? { decision: "deny", grantScope: null }
              : { decision: "allow", grantScope: null };
          approval.answer = answer;
          const narrowed = yield* send(answer);
          if (Result.isSuccess(narrowed)) {
            yield* settle(settledDecision(answer));
            yield* explainConfirmed(answer);
            return;
          }
          if (dimDecisionCancelled(narrowed.failure)) {
            yield* settle(undefined, "cancelled");
            return;
          }
          if (dimDecisionSettled(narrowed.failure)) {
            yield* settle(undefined, "cancelled");
            yield* explainUnconfirmed(answer);
            return;
          }
          return yield* failResponse(narrowed.failure);
        }),
        unloadThread: Effect.fn("DimAdapter.unloadThread")(function* () {
          const session = threadState;
          if (session === null) return;
          yield* detachMcp;
          yield* connection
            .request("session.detach", { sessionId: session.sessionId })
            .pipe(Effect.ignore);
          threadState = null;
          instructionsKnown = null;
          instructionsTried = null;
        }),
        readThreadSnapshot: Effect.fn("DimAdapter.readThreadSnapshot")(function* (
          snapshotInput: ProviderAdapter.ProviderAdapterReadThreadSnapshotInput,
        ) {
          const session = threadState;
          const wanted = snapshotInput.providerThread.nativeThreadRef?.nativeId;
          // An import opens the session for this native thread without registering it.
          const importing = threadState === null && pendingImport === wanted;
          if (
            wanted === undefined ||
            wanted === null ||
            (session?.sessionId !== wanted && !importing)
          ) {
            return yield* new ProviderAdapter.ProviderAdapterReadThreadSnapshotError({
              driver: DIM_PROVIDER,
              providerThreadId: snapshotInput.providerThread.id,
              cause: "Dim snapshot requested for a thread this session does not host",
            });
          }
          const collected = yield* readHistory(wanted).pipe(
            Effect.mapError(
              (cause) =>
                new ProviderAdapter.ProviderAdapterReadThreadSnapshotError({
                  driver: DIM_PROVIDER,
                  providerThreadId: snapshotInput.providerThread.id,
                  cause,
                }),
            ),
          );
          const snapshot = buildDimThreadSnapshot({
            events: collected,
            threadId: snapshotInput.providerThread.appThreadId ?? input.threadId,
            ids: {
              message: (nativeItemId) =>
                idAllocator.derive.messageFromProviderItem({
                  driver: DIM_PROVIDER,
                  nativeItemId,
                }),
            },
          });
          return {
            providerThread: snapshotInput.providerThread,
            messages: snapshot.messages,
            reasoningMessageIds: snapshot.reasoningMessageIds,
            runtimeRequests: [],
          };
        }),
        applyModelSelection: Effect.fn("DimAdapter.applyModelSelection")(
          function* (selectionInput: {
            readonly providerThread: OrchestrationV2ProviderThread;
            readonly modelSelection: ModelSelection;
          }) {
            if (threadState?.providerThread.id !== selectionInput.providerThread.id) return;
            yield* applySelection(selectionInput.modelSelection).pipe(
              Effect.mapError((cause) =>
                isProviderAdapterProtocolError(cause)
                  ? cause
                  : protocolError(`Dim did not apply the model selection: ${cause.message}`),
              ),
            );
          },
        ),
        applyThreadTitle: Effect.fn("DimAdapter.applyThreadTitle")(function* (titleInput: {
          readonly providerThread: OrchestrationV2ProviderThread;
          readonly title: string;
        }) {
          const session = threadState;
          if (session === null || session.providerThread.id !== titleInput.providerThread.id)
            return;
          // A rollback forks a new session, which starts untitled; remember the mirror to reapply.
          appliedTitle = titleInput.title;
          // T3 already owns the title, so the Dim mirror is best effort.
          yield* connection
            .request("session.rename", { sessionId: session.sessionId, title: titleInput.title })
            .pipe(Effect.ignore);
        }),
        rollbackThread: Effect.fn("DimAdapter.rollbackThread")(
          function* (rollbackInput: ProviderAdapter.ProviderAdapterRollbackThreadInput) {
            if (activeTurn !== null) {
              return yield* protocolError("Cannot roll back while a Dim turn is active");
            }
            // `session.fork` needs a rest point: no task or request may still hold the branch.
            if (backgroundTasks.size > 0) {
              return yield* protocolError(
                "Cannot roll back while a Dim background task is running",
              );
            }
            if (pendingApprovals.size > 0 || pendingQuestions.size > 0) {
              return yield* protocolError(
                "Cannot roll back while a Dim request waits for an answer",
              );
            }
            if (!supportsConversationRollback) {
              return yield* protocolError("Dim does not support conversation rollback");
            }
            const sourceNativeId = rollbackInput.providerThread.nativeThreadRef?.nativeId;
            if (sourceNativeId === null || sourceNativeId === undefined) {
              return yield* protocolError("Dim rollback source has no session id");
            }
            const attachedSource = threadState?.sessionId !== sourceNativeId;
            let sourceAttach: unknown;
            if (attachedSource) {
              sourceAttach = yield* connection.request("session.attach", {
                sessionId: sourceNativeId,
              });
              if (recordField(sourceAttach, "running") === true) {
                return yield* protocolError("Dim is still running work in this session");
              }
              threadState = {
                sessionId: sourceNativeId,
                cwd: sessionEntity.cwd,
                providerThread: rollbackInput.providerThread,
              };
              appliedTitle = recordString(sourceAttach, "title") ?? null;
            }
            const history = yield* readHistory(sourceNativeId);
            const cut = dimRollbackCut({ target: rollbackInput.target, events: history });
            if ("unavailable" in cut) return yield* protocolError(cut.unavailable);
            // A fork is Dim's only native truncation: the source keeps the full history and this
            // thread moves to a new session holding just the prefix through the cut.
            const reply = yield* connection.request("session.fork", {
              sessionId: sourceNativeId,
              at: cut.at,
            });
            const forkedSessionId = recordString(reply, "sessionId");
            if (forkedSessionId === undefined) {
              return yield* protocolError("Dim session.fork returned no sessionId");
            }
            const forkedAttach = yield* connection.request("session.attach", {
              sessionId: forkedSessionId,
            });
            const now = yield* DateTime.now;
            const providerThread: OrchestrationV2ProviderThread = {
              ...rollbackInput.providerThread,
              providerSessionId: input.providerSessionId,
              nativeThreadRef: {
                driver: DIM_PROVIDER,
                nativeId: forkedSessionId,
                strength: "strong",
              },
              nativeConversationHeadRef:
                rollbackInput.target.type === "provider_turn"
                  ? rollbackInput.target.providerTurn.nativeTurnRef
                  : null,
              status: "idle",
              lastRunOrdinal:
                rollbackInput.target.appRunOrdinal === 0
                  ? null
                  : rollbackInput.target.appRunOrdinal,
              updatedAt: now,
            };
            threadState = { sessionId: forkedSessionId, cwd: sessionEntity.cwd, providerThread };
            pendingImport = null;
            // The fork copies the source configuration, but not what a runtime applies per turn.
            appliedModel = modelFromAttach(forkedAttach);
            appliedEffort = null;
            appliedPreset = null;
            if (appliedTitle !== null && appliedTitle !== "") {
              yield* connection
                .request("session.rename", { sessionId: forkedSessionId, title: appliedTitle })
                .pipe(Effect.ignore);
            }
            yield* detachMcp;
            const mounted = yield* attachMcp(
              rollbackInput.providerThread.appThreadId ?? input.threadId,
              forkedSessionId,
            ).pipe(Effect.orElseSucceed(() => false));
            // A fork at 0 starts from the creation-time block; put today's sections back.
            yield* reconcileSessionInstructions(
              rollbackInput.providerThread.appThreadId ?? input.threadId,
              forkedSessionId,
              lastRuntimePolicy,
              mounted,
            ).pipe(Effect.timeoutOption(DIM_INSTRUCTIONS_TIMEOUT), Effect.ignore);
            // The old session keeps its history in the daemon; this connection stops hosting it.
            yield* connection
              .request("session.detach", { sessionId: sourceNativeId })
              .pipe(Effect.ignore);
            const kept = history.filter((event) => event.sequence <= cut.at);
            const snapshot = buildDimThreadSnapshot({
              events: kept,
              threadId: rollbackInput.providerThread.appThreadId ?? input.threadId,
              ids: {
                message: (nativeItemId) =>
                  idAllocator.derive.messageFromProviderItem({
                    driver: DIM_PROVIDER,
                    nativeItemId,
                  }),
              },
            });
            return {
              providerThread,
              messages: snapshot.messages,
              runtimeRequests: [],
            };
          },
          (effect, rollbackInput) =>
            effect.pipe(
              Effect.mapError((cause) =>
                isProviderAdapterProtocolError(cause)
                  ? cause
                  : new ProviderAdapter.ProviderAdapterRollbackThreadError({
                      driver: DIM_PROVIDER,
                      providerThreadId: rollbackInput.providerThread.id,
                      checkpointId: rollbackInput.target.checkpointId,
                      cause,
                    }),
              ),
            ),
        ),
        forkThread: Effect.fn("DimAdapter.forkThread")(
          function* (forkInput: ProviderAdapter.ProviderAdapterForkThreadInput) {
            if (activeTurn !== null) {
              return yield* protocolError("Cannot fork while a Dim turn is active");
            }
            lastRuntimePolicy = forkInput.runtimePolicy ?? lastRuntimePolicy;
            const source = forkInput.sourceProviderThread;
            const sourceNativeId = source.nativeThreadRef?.nativeId;
            if (sourceNativeId === null || sourceNativeId === undefined) {
              return yield* protocolError("Dim fork source has no session id");
            }
            const attachedSource = threadState?.sessionId !== sourceNativeId;
            if (attachedSource) {
              yield* connection.request("session.attach", { sessionId: sourceNativeId });
              threadState = {
                sessionId: sourceNativeId,
                cwd: sessionEntity.cwd,
                providerThread: source,
              };
              yield* emit({
                type: "provider_thread.updated",
                driver: DIM_PROVIDER,
                providerThread: source,
              });
            }
            const history = yield* readHistory(sourceNativeId);
            const sourceTurns = (forkInput.sourceProviderTurns ?? []).filter(
              (turn) => turn.providerThreadId === source.id,
            );
            const targetTurn =
              forkInput.providerTurnId === undefined
                ? undefined
                : sourceTurns.find((turn) => turn.id === forkInput.providerTurnId);
            if (forkInput.providerTurnId !== undefined && targetTurn === undefined) {
              return yield* protocolError("Dim fork target turn is missing");
            }
            const targetNativeTurnId =
              targetTurn === undefined
                ? undefined
                : (targetTurn.nativeTurnRef?.nativeId ?? undefined);
            if (targetTurn !== undefined && targetNativeTurnId === undefined) {
              return yield* protocolError("Dim fork target turn has no native id");
            }
            const at =
              targetNativeTurnId === undefined
                ? dimLatestTurnEndSequence(history)
                : dimTurnEndSequence(history, targetNativeTurnId);
            if (at === undefined) {
              return yield* protocolError("Dim fork needs a completed turn as its cut");
            }
            const reply = yield* connection.request("session.fork", {
              sessionId: sourceNativeId,
              at,
            });
            const forkedSessionId = recordString(reply, "sessionId");
            if (forkedSessionId === undefined) {
              return yield* protocolError("Dim session.fork returned no sessionId");
            }
            const forkedAttach = yield* connection.request("session.attach", {
              sessionId: forkedSessionId,
            });
            const now = yield* DateTime.now;
            const providerThread: OrchestrationV2ProviderThread = {
              id: idAllocator.derive.providerThread({
                driver: DIM_PROVIDER,
                providerInstanceId: options.instanceId,
                nativeThreadId: forkedSessionId,
              }),
              driver: DIM_PROVIDER,
              providerInstanceId: options.instanceId,
              providerSessionId: input.providerSessionId,
              appThreadId: forkInput.targetThreadId,
              ownerNodeId: forkInput.ownerNodeId ?? null,
              nativeThreadRef: {
                driver: DIM_PROVIDER,
                nativeId: forkedSessionId,
                strength: "strong",
              },
              nativeConversationHeadRef: null,
              status: "idle",
              firstRunOrdinal: null,
              lastRunOrdinal: null,
              handoffIds: [],
              forkedFrom: {
                providerThreadId: source.id,
                ...(forkInput.providerTurnId === undefined
                  ? {}
                  : { providerTurnId: forkInput.providerTurnId }),
              },
              pendingBackgroundTasks: [],
              createdAt: now,
              updatedAt: now,
            };
            threadState = { sessionId: forkedSessionId, cwd: sessionEntity.cwd, providerThread };
            appliedModel = modelFromAttach(forkedAttach);
            appliedEffort = null;
            appliedPreset = null;
            yield* emit({
              type: "provider_thread.updated",
              driver: DIM_PROVIDER,
              providerThread,
            });
            yield* updateSession("ready");
            const mounted = yield* attachMcp(forkInput.targetThreadId, forkedSessionId).pipe(
              Effect.orElseSucceed(() => false),
            );
            // The fork inherits the source's block; match it to the target thread's own tools.
            yield* reconcileSessionInstructions(
              forkInput.targetThreadId,
              forkedSessionId,
              forkInput.runtimePolicy ?? lastRuntimePolicy,
              mounted,
            ).pipe(Effect.timeoutOption(DIM_INSTRUCTIONS_TIMEOUT), Effect.ignore);
            // The fork borrowed the source session only to read and cut its history.
            if (attachedSource) {
              yield* connection
                .request("session.detach", { sessionId: sourceNativeId })
                .pipe(Effect.ignore);
            }
            return providerThread;
          },
          (effect, forkInput) =>
            effect.pipe(
              Effect.mapError((cause) =>
                isProviderAdapterProtocolError(cause)
                  ? cause
                  : new ProviderAdapter.ProviderAdapterForkThreadError({
                      driver: DIM_PROVIDER,
                      providerThreadId: forkInput.sourceProviderThread.id,
                      cause,
                    }),
              ),
            ),
        ),
      };

      return runtime;
    }),
  } satisfies ProviderAdapter.ProviderAdapter["Service"];
});
