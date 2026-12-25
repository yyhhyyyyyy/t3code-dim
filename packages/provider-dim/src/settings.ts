import { TrimmedString } from "@t3tools/contracts/baseSchemas";
import { CustomModelSetting } from "@t3tools/contracts/model";
import { makeBinaryPathSetting, makeProviderSettingsSchema } from "@t3tools/contracts/settings";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

export const DimSettings = makeProviderSettingsSchema(
  {
    // Clients count Dim as enabled only when settings.json lists this instance; `fork/t3-dim install` writes that entry.
    enabled: Schema.Boolean.pipe(
      Schema.withDecodingDefault(Effect.succeed(true)),
      Schema.annotateKey({ providerSettingsForm: { hidden: true } }),
    ),
    binaryPath: makeBinaryPathSetting("dima").pipe(
      Schema.annotateKey({
        title: "Binary path",
        description: "Path to the Dim CLI. A login-shell PATH resolves `dima`.",
        providerSettingsForm: { placeholder: "dima", clearWhenEmpty: "omit" },
      }),
    ),
    productHome: TrimmedString.pipe(
      Schema.withDecodingDefault(Effect.succeed("")),
      Schema.annotateKey({
        title: "Dim home",
        description:
          "Your Dim home, shared with the dima CLI. Empty uses DIMCODE_HOME, else ~/.dimcode-alpha.",
        providerSettingsForm: {
          placeholder: "~/.dimcode-alpha",
          clearWhenEmpty: "omit",
        },
      }),
    ),
    socketPath: TrimmedString.pipe(
      Schema.withDecodingDefault(Effect.succeed("")),
      Schema.annotateKey({
        title: "Socket override",
        description:
          "Connect to an already running daemon at this socket. A set override never starts a daemon.",
        providerSettingsForm: { placeholder: "", clearWhenEmpty: "omit" },
      }),
    ),
    modelConfigPath: TrimmedString.pipe(
      Schema.withDecodingDefault(Effect.succeed("")),
      Schema.annotateKey({ providerSettingsForm: { hidden: true } }),
    ),
    customModels: Schema.Array(CustomModelSetting).pipe(
      Schema.withDecodingDefault(Effect.succeed([])),
      Schema.annotateKey({ providerSettingsForm: { hidden: true } }),
    ),
  },
  {
    order: ["binaryPath", "productHome", "socketPath"],
  },
);

export type DimSettings = typeof DimSettings.Type;
