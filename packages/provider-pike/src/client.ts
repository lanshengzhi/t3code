import { ProviderDriverKind } from "@t3tools/contracts";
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
      {
        d: "M12 2L17.5 11.5L13.25 10.25V22H10.75V10.25L6.5 11.5L12 2Z",
      },
    ],
  },
});
