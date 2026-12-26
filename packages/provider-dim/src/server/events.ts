import type { MessageId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ProviderOptionDescriptor } from "@t3tools/contracts/model";
import type {
  OrchestrationV2ConversationMessage,
  OrchestrationV2FileSearchResult,
  OrchestrationV2ProviderFailure,
  OrchestrationV2ProviderTurn,
  OrchestrationV2UserInputQuestion,
} from "@t3tools/contracts/orchestrationV2";
import type {
  ProviderApprovalOption,
  ProviderRequestKind,
} from "@t3tools/contracts/providerPolicy";
import type { ToolActivityIcon, ToolActivitySource } from "@t3tools/contracts/providerRuntime";
import type { ServerProviderModel } from "@t3tools/contracts/server";
import { mcpToolPresentation } from "@t3tools/provider-core/server/mcpToolPresentation";
import { splitsSurrogatePair } from "@t3tools/shared/assistantCitations";
import { createModelCapabilities } from "@t3tools/shared/model";
import { formatSearchToolLabel } from "@t3tools/shared/toolActivity";
import * as DateTime from "effect/DateTime";

import {
  DIM_DEFAULT_MODEL_SLUG,
  formatDimModelSlug,
  isRecord,
  recordArray,
  recordField,
  recordNumber,
  recordString,
  userTextFromContent,
  type DimSessionEvent,
} from "./protocol.ts";

export function dimUserInput(data: unknown): { submissionId: string; text: string } | null {
  const submissionId = recordString(data, "submission_id");
  const user = recordField(data, "user");
  if (submissionId === undefined || !isRecord(user)) return null;
  const text = userTextFromContent(recordField(user, "content"));
  return text.trim() === "" ? null : { submissionId, text };
}

/** Runtime state blocks (`<dim-state …>`) arrive as input/message without a submission. */
export function dimStateBlocks(data: unknown): boolean {
  return (
    recordField(data, "submission_id") === undefined && recordArray(data, "blocks") !== undefined
  );
}

export function dimDelta(data: unknown): { requestId: string; delta: string } | null {
  const requestId = recordString(data, "request_id");
  const delta = recordString(data, "delta");
  return requestId === undefined || delta === undefined || delta === ""
    ? null
    : { requestId, delta };
}

export function dimToolUse(data: unknown): {
  callId: string;
  name: string;
  input: Record<string, unknown>;
  mcp: DimMcpIdentity | undefined;
} | null {
  const call = recordField(data, "call");
  if (!isRecord(call)) return null;
  const callId = recordString(call, "id");
  const name = recordString(call, "name");
  if (callId === undefined || name === undefined) return null;
  const input = recordField(call, "input");
  return {
    callId,
    name,
    input: isRecord(input) ? input : {},
    mcp: dimMcpIdentity(recordField(call, "mcp")),
  };
}

export function dimToolResults(
  data: unknown,
): ReadonlyArray<{ callId: string; content: string; isError: boolean; structured: unknown }> {
  const results = recordArray(data, "results") ?? [];
  return results.flatMap((entry) => {
    if (!isRecord(entry)) return [];
    const callId = recordString(entry, "call_id");
    const result = recordField(entry, "result");
    if (callId === undefined || !isRecord(result)) return [];
    const content = recordField(result, "content");
    return [
      {
        callId,
        content: typeof content === "string" ? content : "",
        isError: recordField(result, "isError") === true,
        structured: recordField(result, "structuredContent"),
      },
    ];
  });
}

export interface DimModelProgress {
  readonly sessionId: string;
  readonly turnId: string | null;
  readonly requestId: string | null;
  /** This request's text not yet published as `step/text`. */
  readonly text: string;
  /** Unicode scalars of published `step/text` deltas that precede `text`. */
  readonly textOffset: number;
  readonly thinking: string;
  readonly thinkingOffset: number;
}

export function dimModelProgress(params: unknown): DimModelProgress | null {
  const sessionId = recordString(params, "sessionId");
  if (sessionId === undefined) return null;
  return {
    sessionId,
    turnId: recordString(params, "turnId") ?? null,
    requestId: recordString(params, "requestId") ?? null,
    text: recordString(params, "text") ?? "",
    textOffset: recordNumber(params, "textOffset") ?? 0,
    thinking: recordString(params, "thinking") ?? "",
    thinkingOffset: recordNumber(params, "thinkingOffset") ?? 0,
  };
}

export function dimTurnEnd(data: unknown): {
  turnId: string;
  status: "completed" | "cancelled" | "failed";
  reason: string | null;
} | null {
  const turnId = recordString(data, "turn_id");
  const status = recordString(data, "status");
  if (turnId === undefined) return null;
  if (status !== "completed" && status !== "cancelled" && status !== "failed") return null;
  return {
    turnId,
    status,
    reason: recordString(data, "reason") ?? recordString(data, "error") ?? null,
  };
}

export function dimModelOutputEnd(data: unknown): {
  requestId: string;
  status: "completed" | "failed" | "cancelled";
  detail: string | null;
  failure: unknown;
} | null {
  const requestId = recordString(data, "request_id");
  const status = recordString(data, "status");
  if (requestId === undefined) return null;
  if (status !== "completed" && status !== "failed" && status !== "cancelled") return null;
  return {
    requestId,
    status,
    detail: recordString(data, "error") ?? recordString(data, "reason") ?? null,
    failure: recordField(data, "failure"),
  };
}

const FAILURE_CLASS: Record<string, OrchestrationV2ProviderFailure["class"]> = {
  rate_limited: "usage_limit",
  quota_exhausted: "usage_limit",
  auth_rejected: "permission_error",
  invalid_request: "validation_error",
  context_too_long: "validation_error",
  content_filtered: "validation_error",
  output_limit: "validation_error",
  not_found: "provider_error",
  server_error: "provider_error",
  network: "transport_error",
  malformed_response: "transport_error",
  unknown: "unknown",
};

export function dimProviderFailure(input: {
  readonly error: string | null;
  readonly failure?: unknown;
  readonly resetAt?: string | null;
}): OrchestrationV2ProviderFailure {
  const kind = recordString(input.failure, "kind");
  const reason = recordString(input.failure, "reason");
  const message = reason ?? input.error ?? "Dim turn failed";
  return {
    class: kind === undefined ? "provider_error" : (FAILURE_CLASS[kind] ?? "unknown"),
    message,
    code: kind ?? null,
    retryable: null,
    ...(input.resetAt == null ? {} : { resetAt: input.resetAt }),
  };
}

export type DimToolItemKind =
  | "command_execution"
  | "file_change"
  | "file_search"
  | "web_search"
  | "dynamic_tool";

export function dimToolItemKind(name: string): DimToolItemKind {
  if (name === "exec" || name === "execute") return "command_execution";
  if (name === "write" || name === "edit") return "file_change";
  if (name === "grep" || name === "glob") return "file_search";
  if (name === "web_search") return "web_search";
  return "dynamic_tool";
}

const inputText = (input: Record<string, unknown>, key: string): string | undefined => {
  const value = recordString(input, key)?.trim();
  return value === undefined || value === "" ? undefined : value;
};

/** A path as the model wrote it: Dim grants that exact target, so trimming it changes the name. */
const inputPath = (input: Record<string, unknown>, key: string): string | undefined => {
  const value = recordString(input, key);
  return value === undefined || value === "" ? undefined : value;
};

// Only `request` carries a title; the other actions read as what they do to the team.
const DIM_AGENT_ACTION_TITLES: Readonly<Record<string, string>> = {
  cancel: "Cancel agent task",
  close: "Close agent",
  message: "Message agent",
  read: "Read agent activity",
  list: "List agents",
  inspect: "Inspect agent",
  result: "Read agent result",
  models: "List agent models",
};

/** A Dim call's row title: the title the model gave it, or its action and target. */
export function dimToolTitle(name: string, input: Record<string, unknown>): string | null {
  const path = inputPath(input, "path");
  switch (name) {
    case "exec":
    case "execute":
      return inputText(input, "title") ?? null;
    case "read":
      return path === undefined ? "Read file" : `Read ${path}`;
    case "write":
      return path === undefined ? "Write file" : `Write ${path}`;
    case "edit":
      return path === undefined ? "Edit file" : `Edit ${path}`;
    case "grep":
      return formatSearchToolLabel({ input }) ?? "Searched files";
    case "glob":
      return (
        formatSearchToolLabel({ globPattern: inputText(input, "pattern"), path }) ??
        "Searched files"
      );
    case "web_search": {
      const query = inputText(input, "query");
      return query === undefined ? "Searched the web" : `Searched web for ${query}`;
    }
    case "web_fetch": {
      const url = inputText(input, "url");
      return url === undefined ? "Fetch web page" : `Fetch ${url}`;
    }
    case "skill": {
      const skill = inputText(input, "skill_name");
      return skill === undefined ? "Skill" : `Skill: ${skill}`;
    }
    case "agent":
      return (
        inputText(input, "title") ??
        DIM_AGENT_ACTION_TITLES[inputText(input, "action") ?? ""] ??
        "Agent"
      );
    case "codemode":
      return inputText(input, "title") ?? "Run code";
    case "exec_stop":
      return "Stop background command";
    default:
      return name;
  }
}

// Search results ride the timeline wire, unlike tool output, so their text stays a preview.
const DIM_SEARCH_PREVIEW_CHARS = 8_000;

export function dimSearchPreview(output: string | undefined): string | undefined {
  const text = output?.trim();
  if (!text) return undefined;
  return text.slice(
    0,
    splitsSurrogatePair(text, DIM_SEARCH_PREVIEW_CHARS)
      ? DIM_SEARCH_PREVIEW_CHARS - 1
      : DIM_SEARCH_PREVIEW_CHARS,
  );
}

/** grep and glob results from their structured result, else their text under the search root. */
export function dimFileSearchResults(
  input: Record<string, unknown>,
  output: string | undefined,
  structured: unknown,
): ReadonlyArray<OrchestrationV2FileSearchResult> | undefined {
  let budget = DIM_SEARCH_PREVIEW_CHARS;
  const matches = (recordArray(structured, "matches") ?? []).flatMap((entry) => {
    const fileName = recordString(entry, "file");
    if (!fileName?.trim()) return [];
    const line = recordNumber(entry, "line");
    const content = recordString(entry, "content");
    const fits = content !== undefined && content.length <= budget;
    if (fits) budget -= content.length;
    return [
      {
        fileName,
        ...(line !== undefined && Number.isInteger(line) && line > 0 ? { line } : {}),
        ...(fits ? { preview: content } : {}),
      },
    ];
  });
  if (matches.length > 0) return matches;
  const files = (recordArray(structured, "files") ?? []).flatMap((entry) => {
    const fileName = recordString(entry, "path") ?? recordString(entry, "file");
    return fileName?.trim() ? [{ fileName }] : [];
  });
  if (files.length > 0) return files;
  const root = inputText(input, "path") ?? inputText(input, "pattern");
  const preview = dimSearchPreview(output);
  return root === undefined || preview === undefined ? undefined : [{ fileName: root, preview }];
}

export interface DimMcpIdentity {
  readonly serverId: string;
  readonly toolName: string;
}

/** The `mcp` member Dim adds to tool events once hello asks for `session.mcp.identity`. */
export function dimMcpIdentity(value: unknown): DimMcpIdentity | undefined {
  const serverId = recordString(value, "serverId")?.trim();
  const toolName = recordString(value, "toolName")?.trim();
  return serverId && toolName ? { serverId, toolName } : undefined;
}

// T3 attaches its own tools to each Dim session as the temporary server `t3`.
const T3_TEMPORARY_MCP_SERVER = /^temporary:[^:]+:t3$/u;

export function dimMcpToolPresentation(identity: DimMcpIdentity): {
  readonly toolName: string;
  readonly title: string | null;
  readonly toolIcon?: ToolActivityIcon;
  readonly toolSource?: ToolActivitySource;
} {
  if (T3_TEMPORARY_MCP_SERVER.test(identity.serverId)) {
    return { toolName: `t3-code.${identity.toolName}`, title: null };
  }
  const server = identity.serverId.startsWith("temporary:")
    ? identity.serverId.slice(identity.serverId.lastIndexOf(":") + 1)
    : identity.serverId;
  const { title, ...presentation } = mcpToolPresentation({
    serverName: server,
    toolName: identity.toolName,
  });
  return {
    ...presentation,
    toolName: `${server}.${identity.toolName}`,
    title: title ?? identity.toolName,
  };
}

export function dimToolCalls(
  data: unknown,
): ReadonlyArray<{ callId: string; name: string; input: Record<string, unknown> }> {
  return (recordArray(data, "calls") ?? []).flatMap((entry) => {
    if (!isRecord(entry)) return [];
    const callId = recordString(entry, "id");
    const name = recordString(entry, "name");
    if (callId === undefined || name === undefined) return [];
    const input = recordField(entry, "input");
    return [{ callId, name, input: isRecord(input) ? input : {} }];
  });
}

/** Maps an `ask_user` input to T3 questions; Dim validates its own limits and rejects the rest. */
export function dimAskUserQuestions(
  input: unknown,
): ReadonlyArray<OrchestrationV2UserInputQuestion> | null {
  const raw = recordArray(input, "questions");
  if (raw === undefined || raw.length === 0) return null;
  const questions: Array<OrchestrationV2UserInputQuestion> = [];
  for (const [index, entry] of raw.entries()) {
    if (!isRecord(entry)) return null;
    const question = recordString(entry, "question");
    const options = recordArray(entry, "options");
    if (question === undefined || question.trim() === "" || options === undefined) return null;
    const mapped: Array<OrchestrationV2UserInputQuestion["options"][number]> = [];
    for (const option of options) {
      if (!isRecord(option)) return null;
      const label = recordString(option, "label");
      if (label === undefined || label.trim() === "") return null;
      const description = recordString(option, "description");
      mapped.push({
        label,
        description: description?.trim() ? description : label,
        value: label,
      });
    }
    const header = recordString(entry, "header")?.trim();
    questions.push({
      id: recordString(entry, "id") ?? String(index + 1),
      header: header !== undefined && header !== "" ? header : question,
      question,
      options: mapped,
      ...(entry["multiSelect"] === true ? { multiSelect: true } : {}),
      ...(entry["allowCustom"] === false ? { allowCustomAnswer: false } : {}),
    });
  }
  return questions;
}

export const DIM_RESOURCE_ACCESS_TOOL = "request_resource_access";

export interface DimResourceAccess {
  readonly path: string;
  readonly kind: "file" | "dir";
  readonly mode: "read" | "write";
  /** The requester's own reason, trimmed; Dim composes it into its ask. */
  readonly reason: string;
}

/** A `request_resource_access` grant, or null when Dim's own parser would refuse the call. */
export function dimResourceAccess(input: Record<string, unknown>): DimResourceAccess | null {
  const path = recordString(input, "path")?.trim();
  const kind = recordString(input, "kind");
  const mode = recordString(input, "mode");
  const reason = recordString(input, "reason")?.trim();
  if (
    path === undefined ||
    path === "" ||
    reason === undefined ||
    reason === "" ||
    (kind !== "file" && kind !== "dir") ||
    (mode !== "read" && mode !== "write")
  ) {
    return null;
  }
  return { path, kind, mode, reason };
}

/** A resolved grant target: a POSIX path, a Windows drive path, or a UNC share. */
const dimGrantPathLooksAbsolute = (path: string): boolean =>
  path.startsWith("/") || /^[A-Za-z]:[\\/]/u.test(path) || path.startsWith("\\\\");

/** Quotes a path so invisible characters, such as a trailing space, stay visible. */
export const dimQuotedPath = (path: string): string => `“${path}”`;

/**
 * The path Dim says it will grant. Its ask is `Grant <mode> access to <kind> <path>: <reason>`,
 * and the reason is the requester's own text, so only an ask that ends with exactly that reason
 * names a path; anything else stays unparsed rather than guessed.
 */
export function dimResourceGrantPath(
  reason: string | undefined,
  access: DimResourceAccess,
): string | null {
  const kind = access.kind === "dir" ? "directory" : "file";
  const prefix = `Grant ${access.mode} access to ${kind} `;
  if (reason === undefined || !reason.startsWith(prefix)) return null;
  const rest = reason.slice(prefix.length);
  const suffix = `: ${access.reason}`;
  if (!rest.endsWith(suffix)) return null;
  const path = rest.slice(0, rest.length - suffix.length);
  return dimGrantPathLooksAbsolute(path) ? path : null;
}

export function dimApprovalKind(
  name: string,
  input: Record<string, unknown> = {},
): ProviderRequestKind {
  const resource = name === DIM_RESOURCE_ACCESS_TOOL ? dimResourceAccess(input) : null;
  if (resource !== null) return resource.mode === "write" ? "file-change" : "file-read";
  if (name === "exec" || name === "exec_stop") return "command";
  if (name === "write" || name === "edit") return "file-change";
  if (name === "read" || name === "glob" || name === "grep") return "file-read";
  return "permission";
}

const DIM_APPROVAL_INPUT_PREVIEW_CHARS = 1_200;

function dimApprovalInputPreview(input: Record<string, unknown>): string | null {
  if (Object.keys(input).length === 0) return null;
  let text: string;
  try {
    text = JSON.stringify(input) ?? "";
  } catch {
    return null;
  }
  if (text === "") return null;
  if (text.length <= DIM_APPROVAL_INPUT_PREVIEW_CHARS) return text;
  const end = splitsSurrogatePair(text, DIM_APPROVAL_INPUT_PREVIEW_CHARS)
    ? DIM_APPROVAL_INPUT_PREVIEW_CHARS - 1
    : DIM_APPROVAL_INPUT_PREVIEW_CHARS;
  return `${text.slice(0, end)}…`;
}

/** What an approval asks for, shown in place of the tool's bare name. */
export function dimApprovalPrompt(input: {
  readonly name: string;
  readonly callInput: Record<string, unknown>;
  readonly mcp?: DimMcpIdentity;
}): string {
  const path = inputPath(input.callInput, "path");
  switch (input.name) {
    case "exec":
    case "execute": {
      const command = inputText(input.callInput, "command");
      return command ?? "Run a shell command";
    }
    case "exec_stop": {
      const taskId = inputText(input.callInput, "taskId");
      return taskId === undefined
        ? "Stop a background command"
        : `Stop background command ${taskId}`;
    }
    case "read":
      return path === undefined ? "Read a file" : `Read ${dimQuotedPath(path)}`;
    case "write":
      return path === undefined ? "Write a file" : `Write ${dimQuotedPath(path)}`;
    case "edit":
      return path === undefined ? "Edit a file" : `Edit ${dimQuotedPath(path)}`;
    case "glob": {
      const pattern = inputText(input.callInput, "pattern");
      return pattern === undefined
        ? "Find files"
        : `Find files matching ${pattern}${path === undefined ? "" : ` under ${dimQuotedPath(path)}`}`;
    }
    case "grep": {
      const pattern = inputText(input.callInput, "pattern");
      return pattern === undefined
        ? "Search files"
        : `Search for ${pattern}${path === undefined ? "" : ` in ${dimQuotedPath(path)}`}`;
    }
    case "web_fetch": {
      const url = inputText(input.callInput, "url");
      return url === undefined ? "Fetch a web page" : `Fetch ${url}`;
    }
    case "web_search": {
      const query = inputText(input.callInput, "query");
      return query === undefined ? "Search the web" : `Search the web for ${query}`;
    }
    case "skill": {
      const skill = inputText(input.callInput, "skill_name");
      return skill === undefined ? "Use a Skill" : `Use the Skill ${skill}`;
    }
    case "codemode":
      return inputText(input.callInput, "title") ?? "Run code";
    case "agent":
      return "Manage a Dim agent";
  }
  const presentation = input.mcp === undefined ? null : dimMcpToolPresentation(input.mcp);
  const title = presentation?.title ?? presentation?.toolName ?? input.name;
  const preview = dimApprovalInputPreview(input.callInput);
  return preview === null ? title : `${title}\n${preview}`;
}

/**
 * A resource request has no one-time form: allowing it always lasts the rest of the session, and
 * in a read-only session a write grant would never be honored. The wording says which option
 * allows it because desktop and web keep that option in the overflow menu.
 */
export function dimResourceAccessPrompt(input: {
  readonly access: DimResourceAccess;
  /** The path Dim will actually grant, or null when its ask cannot be read for certain. */
  readonly resolvedPath: string | null;
  /** Dim's full ask, shown verbatim when the path cannot be read for certain. */
  readonly reason?: string;
  readonly blockedByReadOnly: boolean;
}): string {
  const { access } = input;
  const modeNote = input.blockedByReadOnly
    ? "This session is in Supervised (read-only) mode, which never allows writes. Switch to Auto-accept edits or Full access and ask again."
    : 'One-time access isn\'t available; to allow, choose "Allow for this session" (in the "…" menu on desktop and web).';
  if (input.resolvedPath === null) {
    // Dim's ask verbatim: a guessed target would be worse than the whole sentence.
    return `${input.reason ?? access.path} ${modeNote}`;
  }
  const quoted = dimQuotedPath(input.resolvedPath);
  const object =
    access.kind === "dir" ? `the directory ${quoted} and everything inside it` : quoted;
  const verb = access.mode === "write" ? "Read and change" : "Read";
  return input.blockedByReadOnly
    ? `${verb} ${object}. ${modeNote}`
    : `${verb} ${object} for the rest of this session. ${modeNote}`;
}

/** The app asking: the MCP server behind the call, or Dim for its own tools. */
export function dimApprovalAppName(mcp: DimMcpIdentity | undefined): string {
  if (mcp === undefined) return "Dim";
  if (T3_TEMPORARY_MCP_SERVER.test(mcp.serverId)) return "T3 Code";
  return mcp.serverId.startsWith("temporary:")
    ? mcp.serverId.slice(mcp.serverId.lastIndexOf(":") + 1)
    : mcp.serverId;
}

/** The file tool whose approval Dim can turn into a session grant (its own clients' rule). */
export function dimFileGrantTarget(input: {
  readonly name: string;
  readonly callInput: Record<string, unknown>;
}): { readonly mode: "read" | "write" } | null {
  if (input.name !== "read" && input.name !== "write" && input.name !== "edit") return null;
  if (inputPath(input.callInput, "path") === undefined) return null;
  const env = recordString(input.callInput, "env");
  if (env !== undefined && env !== "local") return null;
  return { mode: input.name === "read" ? "read" : "write" };
}

/** Dim's write grant also allows reading, so the session option names both (R6). */
export function dimSessionGrantWarning(input: {
  readonly name: string;
  readonly callInput: Record<string, unknown>;
}): string | undefined {
  if (input.name !== "write" && input.name !== "edit") return undefined;
  const path = inputPath(input.callInput, "path");
  return path === undefined
    ? "Lets Dim read and change this file for the rest of this session."
    : `Lets Dim read and change ${dimQuotedPath(path)} for the rest of this session.`;
}

export const DIM_RESOURCE_ACCESS_WARNING =
  "One-time access isn't available. Allowing it grants access for the rest of this session.";

export function dimApprovalOptions(input: {
  readonly resourceAccess: DimResourceAccess | null;
  /** A write grant this session's read-only preset would refuse anyway. */
  readonly resourceWriteBlocked: boolean;
  /** Whether Dim binds a session grant to the plain allow of this approval. */
  readonly sessionGrant: boolean;
  readonly sessionGrantWarning?: string;
}): ReadonlyArray<ProviderApprovalOption> {
  if (input.resourceAccess !== null) {
    return input.resourceWriteBlocked
      ? [{ decision: "decline", label: "Deny" }]
      : [
          {
            decision: "acceptForSession",
            label: "Allow for this session",
            warning: DIM_RESOURCE_ACCESS_WARNING,
          },
          { decision: "decline", label: "Deny" },
        ];
  }
  return [
    { decision: "accept", label: "Allow once" },
    ...(input.sessionGrant
      ? [
          {
            decision: "acceptForSession" as const,
            label: "Allow for this session",
            ...(input.sessionGrantWarning === undefined
              ? {}
              : { warning: input.sessionGrantWarning }),
          },
        ]
      : []),
    { decision: "decline", label: "Deny" },
  ];
}

/** The reasoning efforts a Dim catalog model declares, with `default` meaning "clear the preference". */
export function dimEffortDescriptor(metadata: unknown): ProviderOptionDescriptor | undefined {
  const reasoning = recordField(metadata, "reasoning");
  if (!isRecord(reasoning) || reasoning["supported"] !== true) return undefined;
  const declared = (recordArray(reasoning, "effortOptions") ?? []).filter(
    (entry): entry is string => typeof entry === "string" && entry.trim() !== "",
  );
  const efforts = [...new Set(declared)];
  if (recordField(reasoning, "off") !== undefined && !efforts.includes("none")) {
    efforts.push("none");
  }
  if (efforts.length === 0) return undefined;
  const current = recordString(reasoning, "effort");
  const chosen = current !== undefined && efforts.includes(current) ? current : "default";
  return {
    id: "effort",
    label: "Reasoning effort",
    type: "select",
    role: "reasoning",
    currentValue: chosen,
    options: [
      {
        id: "default",
        label: "Provider default",
        ...(chosen === "default" ? { isDefault: true } : {}),
      },
      ...efforts.map((effort) => ({
        id: effort,
        label: effort === "none" ? "None" : `${effort[0]?.toUpperCase() ?? ""}${effort.slice(1)}`,
        ...(chosen === effort ? { isDefault: true } : {}),
      })),
    ],
  };
}

export interface DimCatalogModel {
  readonly model: ServerProviderModel;
  readonly contextWindow?: number;
}

export function dimModelFromCatalog(input: {
  readonly providerId: string;
  readonly providerName: string;
  readonly model: unknown;
}): DimCatalogModel | undefined {
  const id = recordString(input.model, "id");
  const name = recordString(input.model, "name") ?? id;
  if (id === undefined || name === undefined) return undefined;
  if (recordString(input.model, "unavailableReason") !== undefined) return undefined;
  const capabilities = recordField(input.model, "capabilities");
  const contextWindow = recordNumber(capabilities, "contextWindow");
  const effort = dimEffortDescriptor(recordField(input.model, "metadata"));
  const optionDescriptors = effort === undefined ? [] : [effort];
  return {
    model: {
      slug: formatDimModelSlug(input.providerId, id),
      name,
      subProvider: input.providerName,
      isCustom: false,
      capabilities: createModelCapabilities({ optionDescriptors }),
    },
    ...(contextWindow === undefined ? {} : { contextWindow }),
  };
}

export function dimDefaultModel(): ServerProviderModel {
  return {
    slug: DIM_DEFAULT_MODEL_SLUG,
    name: "Dim default",
    isCustom: false,
    capabilities: createModelCapabilities({ optionDescriptors: [] }),
  };
}

export function dimModelsFromConfigFile(input: unknown): ReadonlyArray<DimCatalogModel> {
  const providers = recordArray(input, "providers") ?? [];
  return providers.flatMap((provider) => {
    if (!isRecord(provider)) return [];
    const providerId = recordString(provider, "id");
    if (providerId === undefined) return [];
    const models = recordArray(provider, "models") ?? [];
    return models.flatMap((model) => {
      if (!isRecord(model)) return [];
      const id = recordString(model, "id");
      const name = recordString(model, "name") ?? id;
      if (id === undefined || name === undefined) return [];
      const contextWindow = recordNumber(model, "contextWindow");
      return [
        {
          model: {
            slug: formatDimModelSlug(providerId, id),
            name,
            isCustom: false,
            capabilities: createModelCapabilities({ optionDescriptors: [] }),
          } satisfies ServerProviderModel,
          ...(contextWindow === undefined ? {} : { contextWindow }),
        },
      ];
    });
  });
}

export interface DimSnapshotIds {
  readonly message: (nativeItemId: string) => MessageId;
}

export interface DimThreadSnapshotBuild {
  readonly messages: ReadonlyArray<OrchestrationV2ConversationMessage>;
  readonly reasoningMessageIds: ReadonlyArray<MessageId>;
}

interface TextAccumulator {
  readonly firstEventId: string;
  readonly sequence: number;
  readonly createdAt: DateTime.Utc;
  text: string;
}

function createdAtOf(ms: number): DateTime.Utc {
  return DateTime.makeUnsafe(ms);
}

function conversationMessage(input: {
  readonly id: MessageId;
  readonly threadId: ThreadId;
  readonly role: "user" | "assistant";
  readonly text: string;
  readonly createdAt: DateTime.Utc;
  readonly updatedAt: DateTime.Utc;
}): OrchestrationV2ConversationMessage {
  return {
    id: input.id,
    threadId: input.threadId,
    runId: null,
    nodeId: null,
    role: input.role,
    text: input.text,
    attachments: [],
    streaming: false,
    createdBy: input.role === "user" ? "user" : "agent",
    creationSource: "provider",
    createdAt: input.createdAt,
    updatedAt: input.updatedAt,
  };
}

/** Builds T3's messages from a Dim branch history (`session.history` events). */
export function buildDimThreadSnapshot(input: {
  readonly events: ReadonlyArray<DimSessionEvent["event"]>;
  readonly threadId: ThreadId;
  readonly ids: DimSnapshotIds;
}): DimThreadSnapshotBuild {
  const ordered: Array<{
    readonly sequence: number;
    readonly rank: number;
    readonly message: OrchestrationV2ConversationMessage;
    readonly reasoning: boolean;
  }> = [];
  const assistant = new Map<string, TextAccumulator>();
  const reasoning = new Map<string, TextAccumulator>();

  const accumulate = (target: Map<string, TextAccumulator>, event: DimSessionEvent["event"]) => {
    const delta = dimDelta(event.data);
    if (delta === null) return;
    const current = target.get(delta.requestId);
    if (current === undefined) {
      target.set(delta.requestId, {
        firstEventId: event.id,
        sequence: event.sequence,
        createdAt: createdAtOf(event.create_at),
        text: delta.delta,
      });
    } else {
      current.text += delta.delta;
    }
  };

  for (const event of input.events) {
    if (event.type === "input" && event.name === "message") {
      const user = dimUserInput(event.data);
      if (user === null) continue;
      ordered.push({
        sequence: event.sequence,
        rank: 0,
        reasoning: false,
        message: conversationMessage({
          id: input.ids.message(`user:${event.id}`),
          threadId: input.threadId,
          role: "user",
          text: user.text,
          createdAt: createdAtOf(event.create_at),
          updatedAt: createdAtOf(event.create_at),
        }),
      });
      continue;
    }
    if (event.type === "step" && event.name === "text") {
      accumulate(assistant, event);
      continue;
    }
    if (event.type === "step" && event.name === "thinking") {
      accumulate(reasoning, event);
    }
  }

  const appendAssistant = (target: Map<string, TextAccumulator>, prefix: string) => {
    for (const [requestId, value] of [...target.entries()].sort(
      ([, a], [, b]) => a.sequence - b.sequence,
    )) {
      if (value.text.trim() === "") continue;
      const id = input.ids.message(`${prefix}:${requestId}`);
      ordered.push({
        sequence: value.sequence,
        rank: prefix === "reasoning" ? 2 : 1,
        reasoning: prefix === "reasoning",
        message: conversationMessage({
          id,
          threadId: input.threadId,
          role: "assistant",
          text: value.text,
          createdAt: value.createdAt,
          updatedAt: value.createdAt,
        }),
      });
    }
  };
  appendAssistant(assistant, "assistant");
  appendAssistant(reasoning, "reasoning");
  ordered.sort((left, right) => left.sequence - right.sequence || left.rank - right.rank);
  const messages = ordered.map((entry) => entry.message);
  const reasoningIds = ordered.filter((entry) => entry.reasoning).map((entry) => entry.message.id);

  return { messages, reasoningMessageIds: reasoningIds };
}

/** The branch sequence of a turn's `turn/end`, the rest point `session.fork` accepts. */
export function dimTurnEndSequence(
  events: ReadonlyArray<DimSessionEvent["event"]>,
  turnId: string,
): number | undefined {
  for (const event of events) {
    if (event.type !== "turn" || event.name !== "end") continue;
    if (dimTurnEnd(event.data)?.turnId === turnId) return event.sequence;
  }
  return undefined;
}

/** The newest `turn/end` sequence in a branch history. */
export function dimLatestTurnEndSequence(
  events: ReadonlyArray<DimSessionEvent["event"]>,
): number | undefined {
  let latest: number | undefined;
  for (const event of events) {
    if (event.type === "turn" && event.name === "end") latest = event.sequence;
  }
  return latest;
}

/**
 * The `session.fork` cut that keeps only the rollback target's history: the target turn's own
 * `turn/end`, or 0 for a rollback to the conversation start.
 */
export function dimRollbackCut(input: {
  readonly target:
    | { readonly type: "thread_start" }
    | {
        readonly type: "provider_turn";
        readonly providerTurn: Pick<OrchestrationV2ProviderTurn, "nativeTurnRef">;
      };
  readonly events: ReadonlyArray<DimSessionEvent["event"]>;
}): { readonly at: number } | { readonly unavailable: string } {
  if (input.target.type === "thread_start") return { at: 0 };
  const ref = input.target.providerTurn.nativeTurnRef;
  if (ref === null || ref.nativeId === null || ref.strength !== "strong") {
    return { unavailable: "The rollback target turn has no native Dim turn id" };
  }
  const at = dimTurnEndSequence(input.events, ref.nativeId);
  return at === undefined
    ? { unavailable: `Dim history has no end for turn ${ref.nativeId}` }
    : { at };
}
