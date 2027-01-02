import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import { defineProviderClient } from "@t3tools/provider-core/client";

import { PikeSettings } from "./settings.ts";

export const pikeClient = defineProviderClient({
  driverKind: ProviderDriverKind.make("pike"),
  label: "Pike",
  settingsSchema: PikeSettings,
  icon: {
    viewBox: "0 0 24 24",
    fill: { light: "#0F0F0F", dark: "#F5F5F5" },
    paths: [
      // Forward-thrusting "P" whose bowl tapers into a pike's lance tip.
      {
        d: "M3.5 21L7 3H12.8L21.5 9L13.8 14.5H9.8L7.8 21H3.5ZM10.5 6.5L9.1 11.5H12.3L16.2 9L12.5 6.5H10.5Z",
        fillRule: "evenodd",
      },
    ],
  },
});
