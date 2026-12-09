import { assert, describe, it } from "@effect/vitest";
import * as Schema from "effect/Schema";

import { pikeClient } from "./client.ts";
import { PikeSettings } from "./settings.ts";

const decodePikeSettings = Schema.decodeSync(PikeSettings);

describe("pikeClient & PikeSettings", () => {
  it("defines the browser-safe Pike client metadata and icon", () => {
    assert.strictEqual(pikeClient.driverKind, "pike");
    assert.strictEqual(pikeClient.label, "Pike");
    assert.strictEqual(pikeClient.settingsSchema, PikeSettings);
    assert.isDefined(pikeClient.icon);
    assert.isAtLeast(pikeClient.icon!.paths.length, 1);
    assert.strictEqual(pikeClient.icon!.viewBox, "0 0 24 24");
  });

  it("decodes PikeSettings defaults matching ADR-0008", () => {
    const defaults = decodePikeSettings({});
    assert.deepStrictEqual(defaults, {
      enabled: false,
      binaryPath: "pike",
      daemonSocketPath: "",
      promptCacheScope: "config",
      defaultCodemode: "config",
      projectTrustPolicy: "respect_pike",
      customModels: [],
    });
  });

  it("accepts explicit binary, daemon socket, cache scope, codemode, and trust policy overrides", () => {
    const decoded = decodePikeSettings({
      enabled: true,
      binaryPath: "/usr/local/bin/pike",
      daemonSocketPath: "/run/user/1000/pike.sock",
      promptCacheScope: "session",
      defaultCodemode: "only",
      projectTrustPolicy: "never",
    });
    assert.strictEqual(decoded.enabled, true);
    assert.strictEqual(decoded.binaryPath, "/usr/local/bin/pike");
    assert.strictEqual(decoded.daemonSocketPath, "/run/user/1000/pike.sock");
    assert.strictEqual(decoded.promptCacheScope, "session");
    assert.strictEqual(decoded.defaultCodemode, "only");
    assert.strictEqual(decoded.projectTrustPolicy, "never");
  });
});
