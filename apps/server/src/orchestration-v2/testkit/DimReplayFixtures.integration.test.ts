import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as Effect from "effect/Effect";
import { describe } from "@effect/vitest";

import { DimOrchestratorReplayHarness } from "../Adapters/DimAdapterV2.testkit.ts";
import { itRunsReplayFixtures, runReplayFixture } from "./ProviderReplayFixtures.ts";

describe("Dim replay fixtures", () => {
  itRunsReplayFixtures("dim", (input) =>
    runReplayFixture({ ...input, harness: DimOrchestratorReplayHarness }).pipe(
      Effect.provide(NodeCrypto.layerSecureRandom),
    ),
  );
});
