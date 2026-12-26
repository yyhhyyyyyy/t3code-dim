// oxlint-disable effecttsgo/node-builtin-import -- the stamp verifies synchronously while reading a session's config.
import * as NodeCrypto from "node:crypto";

import type { AgentFeedbackMode } from "@t3tools/contracts/settings";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import type { McpProviderSessionConfig } from "@t3tools/provider-core/server/mcpSession";
import {
  T3_CODE_BROWSER_TOOL_INSTRUCTIONS,
  T3_CODE_DEVICE_TOOL_INSTRUCTIONS,
  t3CodeOrchestrationSections,
} from "@t3tools/provider-core/server/orchestrationInstructions";
import { buildRuntimeInstructions } from "@t3tools/provider-core/server/runtimeInstructions";

const STAMP_PREFIX = "\n<!-- t3-code-instructions:sha256=";
const STAMP = /^\n<!-- t3-code-instructions:sha256=([0-9a-f]{64}) -->$/u;

const sha256 = (text: string) => NodeCrypto.createHash("sha256").update(text, "utf8").digest("hex");

/**
 * T3's instructions for a Dim session it created. Sections switch as a whole: no T3 MCP mount
 * leaves only the runtime block, and each permission adds or drops its own section.
 */
export function dimSessionInstructions(input: {
  readonly runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy;
  readonly agentFeedback: AgentFeedbackMode;
  readonly mcp: McpProviderSessionConfig | undefined;
}): string {
  const mcp = input.mcp;
  const browser =
    mcp !== undefined && (mcp.capabilities?.has("preview") ?? mcp.browserToolsAvailable);
  const device = mcp !== undefined && mcp.capabilities?.has("device") === true;
  const body = [
    buildRuntimeInstructions({
      harness: "Dim",
      // Claiming a feedback tool the session cannot call would be worse than omitting the line.
      agentFeedback: mcp === undefined ? "off" : input.agentFeedback,
      runtimePolicy: input.runtimePolicy,
      // A delegated child never watches pull requests, so it gets neither the block nor its tools.
      pullRequestLinking: mcp !== undefined && mcp.subagent !== true,
    }),
    ...(mcp === undefined ? [] : [t3CodeOrchestrationSections(false).join("\n\n")]),
    ...(browser ? [T3_CODE_BROWSER_TOOL_INSTRUCTIONS.trim()] : []),
    ...(device ? [T3_CODE_DEVICE_TOOL_INSTRUCTIONS] : []),
  ].join("\n\n");
  return `${body}\n<!-- t3-code-instructions:sha256=${sha256(body)} -->`;
}

/**
 * The text T3 wrote, if the session still holds it unchanged. The trailing stamp covers every
 * byte before it, so one edited or appended character (inside a block too) means not ours.
 */
export function dimInstructionsWrittenByT3(text: string): string | undefined {
  const index = text.lastIndexOf(STAMP_PREFIX);
  if (index === -1) return undefined;
  const stamp = STAMP.exec(text.slice(index));
  if (stamp === null) return undefined;
  const body = text.slice(0, index);
  return sha256(body) === stamp[1] ? body : undefined;
}
