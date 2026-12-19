import { withoutUnsetPrismRoles } from "@t3tools/contracts/prism";
import type { ServerSettings } from "@t3tools/contracts/settings";

/** Drop empty Color lists and the default Run of 1 from old whole-kit overrides so projects inherit them. */
export function migratePrismRoleOverrides(settings: ServerSettings): ServerSettings {
  if (settings.prismRoleOverridesPartial) return settings;
  const entries = Object.entries(settings.projectSettingsOverrides);
  if (!entries.some(([, entry]) => entry.prismRoles !== undefined)) return settings;
  const projectSettingsOverrides = Object.fromEntries(
    entries.flatMap(([projectId, entry]) => {
      const next = withoutUnsetPrismRoles(entry);
      return Object.keys(next).length === 0 ? [] : [[projectId, next]];
    }),
  );
  return { ...settings, projectSettingsOverrides, prismRoleOverridesPartial: true };
}
