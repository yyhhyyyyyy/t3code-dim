import { assert } from "@effect/vitest";
import type { ProviderReplayTranscript } from "@t3tools/contracts/orchestrationV2";

import type { OrchestratorV2ScenarioResult } from "../OrchestratorScenario.ts";
import {
  assertAssistantTextIncludes,
  assertBaseProjection,
  assertRuntimeRequestCounts,
  assertSemanticProjectionIntegrity,
  assertTurnItemTypes,
  assertUserMessageInputIntents,
  assertUserMessagesInclude,
  assertVisibleTurnItemsMirrorLocalTurnItems,
  MESSAGE_STEERING_INITIAL_PROMPT,
  MESSAGE_STEERING_STEER_PROMPT,
  PROVIDER_THREAD_RESUME_FIRST_PROMPT,
  PROVIDER_THREAD_RESUME_SECOND_PROMPT,
  projectionFor,
  TOOL_CALL_WRITE_PROMPT,
} from "./shared.ts";
import { TOOL_CALL_DENIED_WRITE_PROMPT } from "./tool_call_denied_write/input.ts";
import { DIM_CODE_MODE_PROMPT } from "./dim_code_mode/input.ts";
import { DIM_SKILL_PROMPT } from "./dim_skill_mention/input.ts";
import { assertPlanQuestionsOutputBase } from "./plan_questions/codex_output.ts";
import { assertSimpleOutput } from "./simple/codex_output.ts";
import { assertMultiTurnOutput } from "./multi_turn/codex_output.ts";
import { assertQueuedTurnOutput } from "./queued_turn/codex_output.ts";
import { assertTurnInterruptOutput } from "./turn_interrupt/codex_output.ts";

const DIM = "dim";

function assertDimBase(result: OrchestratorV2ScenarioResult, transcript: ProviderReplayTranscript) {
  assert.equal(transcript.provider, DIM);
  return projectionFor(result, transcript.scenario);
}

export function assertDimSimpleOutput(
  result: OrchestratorV2ScenarioResult,
  transcript: ProviderReplayTranscript,
) {
  assertDimBase(result, transcript);
  assertSimpleOutput(result, transcript);
}

export function assertDimMultiTurnOutput(
  result: OrchestratorV2ScenarioResult,
  transcript: ProviderReplayTranscript,
) {
  assertDimBase(result, transcript);
  assertMultiTurnOutput(result, transcript);
}

export function assertDimQueuedTurnOutput(
  result: OrchestratorV2ScenarioResult,
  transcript: ProviderReplayTranscript,
) {
  assertDimBase(result, transcript);
  assertQueuedTurnOutput(result, transcript);
}

export function assertDimTurnInterruptOutput(
  result: OrchestratorV2ScenarioResult,
  transcript: ProviderReplayTranscript,
) {
  assertDimBase(result, transcript);
  assertTurnInterruptOutput(result, transcript);
}

export function assertDimMessageSteeringOutput(
  result: OrchestratorV2ScenarioResult,
  transcript: ProviderReplayTranscript,
) {
  const projection = assertDimBase(result, transcript);
  assertBaseProjection({ result, transcript, runCount: 1, runStatuses: ["completed"] });
  assertSemanticProjectionIntegrity(projection);
  assertVisibleTurnItemsMirrorLocalTurnItems(projection);
  assertTurnItemTypes(projection, ["user_message", "assistant_message"]);
  assertRuntimeRequestCounts(projection, { total: 0 });
  assertUserMessagesInclude(projection, [
    MESSAGE_STEERING_INITIAL_PROMPT,
    MESSAGE_STEERING_STEER_PROMPT,
  ]);
  assertUserMessageInputIntents(projection, ["turn_start", "steer"]);
  assertAssistantTextIncludes(projection, "steering fixture observed");
  assert.equal(projection.runs.length, 1, "steering must attach to the active run");
  assert.equal(
    projection.providerTurns.length,
    1,
    "active steering must not create a new provider turn",
  );
}

export function assertDimProviderThreadResumeOutput(
  result: OrchestratorV2ScenarioResult,
  transcript: ProviderReplayTranscript,
) {
  const hellos = transcript.entries.filter(
    (entry) =>
      entry.type === "expect_outbound" &&
      typeof entry.frame === "object" &&
      entry.frame !== null &&
      Reflect.get(entry.frame, "method") === "hello",
  );
  assert.lengthOf(hellos, 2, "the idle release must open a second Dim connection");

  const projection = assertDimBase(result, transcript);
  assertBaseProjection({
    result,
    transcript,
    runCount: 2,
    runStatuses: ["completed", "completed"],
  });
  assertSemanticProjectionIntegrity(projection);
  assertUserMessagesInclude(projection, [
    PROVIDER_THREAD_RESUME_FIRST_PROMPT,
    PROVIDER_THREAD_RESUME_SECOND_PROMPT,
  ]);
  assert.lengthOf(projection.providerThreads, 1, "resume must keep one provider thread");
  const answers = projection.turnItems.flatMap((item) =>
    item.type === "assistant_message" ? [item.text] : [],
  );
  assert.lengthOf(answers, 2);
  assert.include(
    answers[1],
    "provider thread resume fixture first turn complete",
    "the resumed session must remember the first answer",
  );
  assert.include(answers[1], "provider thread resume fixture second turn complete");
}

export function assertDimToolCallDeniedWriteOutput(
  result: OrchestratorV2ScenarioResult,
  transcript: ProviderReplayTranscript,
) {
  assertBaseProjection({ result, transcript, runCount: 1, runStatuses: ["completed"] });
  const projection = assertDimBase(result, transcript);
  assertSemanticProjectionIntegrity(projection);
  assertVisibleTurnItemsMirrorLocalTurnItems(projection);
  assertUserMessagesInclude(projection, [TOOL_CALL_DENIED_WRITE_PROMPT]);
  assertRuntimeRequestCounts(projection, { total: 1, resolved: 1 });
  assert.deepEqual(
    projection.runtimeRequests.map((request) => request.decision),
    ["decline"],
  );
  const commands = projection.turnItems.filter((item) => item.type === "command_execution");
  assert.lengthOf(commands, 1);
  assert.deepEqual(
    commands.map((item) => item.status),
    ["failed"],
  );
  assertAssistantTextIncludes(projection, "write permission denied");
}

export function assertDimToolCallReadOnlyOnRequestOutput(
  result: OrchestratorV2ScenarioResult,
  transcript: ProviderReplayTranscript,
) {
  assertBaseProjection({ result, transcript, runCount: 1, runStatuses: ["completed"] });
  const projection = assertDimBase(result, transcript);
  assertSemanticProjectionIntegrity(projection);
  assertVisibleTurnItemsMirrorLocalTurnItems(projection);
  assertUserMessagesInclude(projection, [TOOL_CALL_WRITE_PROMPT]);
  assertRuntimeRequestCounts(projection, { total: 1, resolved: 1 });
  assert.deepEqual(
    projection.runtimeRequests.map((request) => request.decision),
    ["accept"],
  );
  const writes = projection.turnItems.filter((item) => item.type === "file_change");
  assert.lengthOf(writes, 1);
  assert.strictEqual(writes[0]?.status, "completed");
  assert.isString(writes[0]?.type === "file_change" ? writes[0].diffStr : undefined);
  const commands = projection.turnItems.filter((item) => item.type === "command_execution");
  assert.lengthOf(commands, 1);
  assert.strictEqual(commands[0]?.status, "completed");
  assertAssistantTextIncludes(projection, "Wrote the file.");
}

export function assertDimPlanQuestionsOutput(
  result: OrchestratorV2ScenarioResult,
  transcript: ProviderReplayTranscript,
) {
  assertDimBase(result, transcript);
  assertPlanQuestionsOutputBase(result, transcript);
}

export function assertDimSkillMentionOutput(
  result: OrchestratorV2ScenarioResult,
  transcript: ProviderReplayTranscript,
) {
  const projection = assertDimBase(result, transcript);
  assertBaseProjection({ result, transcript, runCount: 1, runStatuses: ["completed"] });
  assertSemanticProjectionIntegrity(projection);
  // The app keeps the operator's own words; only what Dim receives carries its token.
  assertUserMessagesInclude(projection, [DIM_SKILL_PROMPT]);
  assertAssistantTextIncludes(projection, "skill fixture complete");
  const submitted: Array<string | undefined> = [];
  for (const entry of transcript.entries) {
    const frame = entry.type === "expect_outbound" ? entry.frame : undefined;
    if (typeof frame !== "object" || frame === null) continue;
    if (Reflect.get(frame, "method") !== "session.submit") continue;
    const params = Reflect.get(frame, "params") as {
      readonly user?: { readonly content?: ReadonlyArray<unknown> };
    };
    const first = params.user?.content?.[0] as { readonly text?: unknown } | undefined;
    submitted.push(typeof first?.text === "string" ? first.text : undefined);
  }
  assert.lengthOf(submitted, 1, "the turn submits once");
  assert.isTrue(submitted[0]?.startsWith("Use /skill:dimfixture and reply"));
}

export function assertDimCodeModeOutput(
  result: OrchestratorV2ScenarioResult,
  transcript: ProviderReplayTranscript,
) {
  const projection = assertDimBase(result, transcript);
  assertBaseProjection({ result, transcript, runCount: 1, runStatuses: ["completed"] });
  assertSemanticProjectionIntegrity(projection);
  assertUserMessagesInclude(projection, [DIM_CODE_MODE_PROMPT]);
  assertAssistantTextIncludes(projection, "code mode fixture complete");
  const tools = projection.turnItems.filter((item) => item.type === "dynamic_tool");
  assert.lengthOf(tools, 1, "only the parent Code Mode call gets a row");
  assert.strictEqual(tools[0]?.title, "Run code");
  const output = tools[0]?.type === "dynamic_tool" ? (tools[0].output ?? "") : "";
  assert.include(output, "→ read");
  assert.include(output, "← read:");
  assert.include(output, "code mode child content");
}
