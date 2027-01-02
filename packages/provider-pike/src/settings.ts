// Shared with the client settings form; keep schema code browser-safe.
import { TrimmedString } from "@t3tools/contracts/baseSchemas";
import { CustomModelSetting } from "@t3tools/contracts/model";
import { makeBinaryPathSetting, makeProviderSettingsSchema } from "@t3tools/contracts/settings";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

export const PikePromptCacheScopeSetting = Schema.Literals(["config", "prefix", "session", "off"]);
export type PikePromptCacheScopeSetting = typeof PikePromptCacheScopeSetting.Type;

export const PikeDefaultCodemodeSetting = Schema.Literals(["config", "off", "on", "only"]);
export type PikeDefaultCodemodeSetting = typeof PikeDefaultCodemodeSetting.Type;

export const PikeProjectTrustPolicySetting = Schema.Literals(["respect_pike", "always", "never"]);
export type PikeProjectTrustPolicySetting = typeof PikeProjectTrustPolicySetting.Type;

export const PikeSettings = makeProviderSettingsSchema(
  {
    enabled: Schema.Boolean.pipe(
      Schema.withDecodingDefault(Effect.succeed(false)),
      Schema.annotateKey({ providerSettingsForm: { hidden: true } }),
    ),
    binaryPath: makeBinaryPathSetting("pike").pipe(
      Schema.annotateKey({
        title: "Binary path",
        description: "Path to the Pike coding agent binary.",
        providerSettingsForm: { placeholder: "pike", clearWhenEmpty: "omit" },
      }),
    ),
    daemonSocketPath: TrimmedString.pipe(
      Schema.withDecodingDefault(Effect.succeed("")),
      Schema.annotateKey({
        title: "Daemon socket path",
        description: "Leave blank to let T3 Code manage a private Pike daemon.",
        providerSettingsForm: { placeholder: "Automatic", clearWhenEmpty: "omit" },
      }),
    ),
    promptCacheScope: PikePromptCacheScopeSetting.pipe(
      Schema.withDecodingDefault(Effect.succeed("config")),
      Schema.annotateKey({
        title: "Prompt cache scope",
        description:
          "Controls Pike's prompt cache routing scope. Use Pike config to inherit config.json.",
        providerSettingsForm: {
          control: "select",
          options: [
            { value: "config", label: "Use Pike config" },
            { value: "prefix", label: "Prefix" },
            { value: "session", label: "Session" },
            { value: "off", label: "Off" },
          ],
        },
      }),
    ),
    defaultCodemode: PikeDefaultCodemodeSetting.pipe(
      Schema.withDecodingDefault(Effect.succeed("config")),
      Schema.annotateKey({
        title: "Default codemode",
        description: "Default script execution mode for new Pike threads.",
        providerSettingsForm: {
          control: "select",
          options: [
            { value: "config", label: "Use Pike config" },
            { value: "off", label: "Off" },
            { value: "on", label: "On" },
            { value: "only", label: "Only" },
          ],
        },
      }),
    ),
    projectTrustPolicy: PikeProjectTrustPolicySetting.pipe(
      Schema.withDecodingDefault(Effect.succeed("respect_pike")),
      Schema.annotateKey({
        title: "Project trust policy",
        description:
          "How T3 Code applies project-local .pike/ configuration without editing trust.json.",
        providerSettingsForm: {
          control: "select",
          options: [
            { value: "respect_pike", label: "Respect Pike trust" },
            { value: "always", label: "Always trust" },
            { value: "never", label: "Never trust" },
          ],
        },
      }),
    ),
    customModels: Schema.Array(CustomModelSetting).pipe(
      Schema.withDecodingDefault(Effect.succeed([])),
      Schema.annotateKey({ providerSettingsForm: { hidden: true } }),
    ),
  },
  {
    order: [
      "binaryPath",
      "daemonSocketPath",
      "promptCacheScope",
      "defaultCodemode",
      "projectTrustPolicy",
    ],
  },
);
export type PikeSettings = typeof PikeSettings.Type;
