import { assert, it } from "@effect/vitest";

import { dimReplayRequestMatches } from "./testing.ts";

it("excuses only a recorded session.create append prompt", () => {
  const expected = { cwd: "/workspace", interactive: true };
  assert.isTrue(
    dimReplayRequestMatches("session.create", expected, {
      ...expected,
      appendSystemPrompt: "recorded later",
    }),
  );
  assert.isFalse(
    dimReplayRequestMatches("session.attach", expected, {
      ...expected,
      appendSystemPrompt: "not an attach field",
    }),
  );
  assert.isFalse(
    dimReplayRequestMatches("session.create", expected, {
      ...expected,
      nested: { appendSystemPrompt: "not top level" },
    }),
  );
  assert.isFalse(
    dimReplayRequestMatches(
      "session.create",
      { ...expected, appendSystemPrompt: "kept" },
      expected,
    ),
  );
  assert.isFalse(
    dimReplayRequestMatches("session.create", expected, { ...expected, appendSystemPrompt: 42 }),
  );
  assert.isFalse(
    dimReplayRequestMatches("session.create", expected, {
      ...expected,
      appendSystemPrompt: { text: "object" },
    }),
  );
  assert.isFalse(
    dimReplayRequestMatches("session.create", expected, { ...expected, appendSystemPrompt: null }),
  );
});
