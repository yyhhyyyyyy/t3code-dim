import { assert, describe, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";

import { makeDimSessionManagement } from "./sessionManagement.ts";
import type { DimConnection } from "./transport.ts";

const WORKSPACE_ROOT = "/workspace/dim";

const daemon = {
  connect: () =>
    Effect.succeed<DimConnection>({
      hello: {
        instanceId: "dim-test",
        serverVersion: "0.0.0",
        protocolVersion: 4,
        daemonProfile: { kind: "configured" },
      },
      request: (method) =>
        method === "session.catalog"
          ? Effect.succeed({
              sessions: [
                {
                  sessionId: "dim-session-1",
                  cwd: WORKSPACE_ROOT,
                  title: "Earlier work",
                  updatedAt: 1_700_000_000_000,
                },
              ],
              nextCursor: null,
            })
          : Effect.die(`unexpected Dim request ${method}`),
      notices: Stream.never,
      approvalResolved: () => undefined,
      closed: Effect.never,
    }),
};

describe("makeDimSessionManagement", () => {
  it.effect("lists the workspace's Dim sessions as loadable and resumable, never deletable", () =>
    Effect.gen(function* () {
      const manager = makeDimSessionManagement(daemon);
      const listed = yield* manager.listSessions({ cwd: WORKSPACE_ROOT });
      assert.deepEqual(
        listed.sessions.map((session) => [session.sessionId, session.title, session.updatedAt]),
        [["dim-session-1", "Earlier work", "2023-11-14T22:13:20.000Z"]],
      );
      assert.isTrue(listed.canLoad);
      assert.isTrue(listed.canResume);
      assert.isFalse(listed.canDelete);
      const deleted = yield* manager
        .deleteSession({ cwd: WORKSPACE_ROOT, sessionId: "dim-session-1" })
        .pipe(Effect.flip);
      assert.strictEqual(deleted.reason, "session_delete_unsupported");
      const logout = yield* manager.logout(WORKSPACE_ROOT).pipe(Effect.flip);
      assert.strictEqual(logout.reason, "logout_unsupported");
    }),
  );
});
