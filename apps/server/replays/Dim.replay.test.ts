import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as Effect from "effect/Effect";
import { describe } from "@effect/vitest";

import { DimOrchestratorReplayHarness } from "../src/orchestration-v2/Adapters/DimAdapter.testkit.ts";
import { itRunsReplayFixtures, runReplayFixture } from "../testkit/ProviderReplayFixtures.ts";

describe("Dim replay fixtures", () => {
  itRunsReplayFixtures("dim", (input) =>
    runReplayFixture({ ...input, harness: DimOrchestratorReplayHarness }).pipe(
      Effect.provide(NodeCrypto.layerSecureRandom),
    ),
  );
});
