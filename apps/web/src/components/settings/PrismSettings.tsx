import {
  isPrismRunGroupRole,
  PRISM_ROLE_DESCRIPTIONS,
  PRISM_ROLE_LABELS,
  PrismLane,
  type Color,
} from "@t3tools/contracts";
import { msg, T, useGT, useMessages, type Msg } from "gt-react";
import { type ReactNode, useState } from "react";
import { useEnvironmentProviders } from "../../state/environments";
import {
  ChevronRightIcon,
  FlameIcon,
  MonitorIcon,
  HammerIcon,
  ListChecksIcon,
  PencilRulerIcon,
  ScaleIcon,
  SearchCheckIcon,
  SearchIcon,
} from "lucide-react";
import { getCustomModelOptionsByInstance } from "../../modelSelection";
import {
  applyProviderInstanceSettings,
  deriveProviderInstanceEntries,
} from "../../providerInstances";
import { cn } from "../../lib/utils";
import { EMPTY_SERVER_PROVIDERS } from "../../state/server";
import { Button } from "../ui/button";
import { Collapsible, CollapsiblePanel, CollapsibleTrigger } from "../ui/collapsible";
import { Toggle, ToggleGroup } from "../ui/toggle-group";
import { ChromeriaFeatureMark } from "../ChromeriaFeatureMark";
import { SettingsGroup } from "./SettingsGroup";
import { useSettingsScope } from "./SettingsScopeContext";
import { SettingsPageContainer, SettingsSection } from "./settingsLayout";
import { useScopedSettings } from "./useScopedSettings";
import { useScopedModelDisabledReason } from "./useScopedModelAvailability";
import { planPrismRolesReset } from "./PrismSettings.logic";
import { usePrismSettingsSave } from "./usePrismSettingsSave";
import { ColorList } from "./ColorList";
import {
  colorProviderChoices,
  findColorChoice,
  type ColorProviderChoice,
} from "./ColorPicker.logic";

const PAGE_ROLES = [
  "planner",
  "researcher",
  "designer",
  "worker",
  "computer-use",
  "roast",
  "reviewer",
  "judge",
] as const;
type PageRole = (typeof PAGE_ROLES)[number];

const ROLE_ICONS: Record<PageRole, ReactNode> = {
  planner: <ListChecksIcon />,
  researcher: <SearchIcon />,
  designer: <PencilRulerIcon />,
  worker: <HammerIcon />,
  "computer-use": <MonitorIcon />,
  roast: <FlameIcon />,
  reviewer: <SearchCheckIcon />,
  judge: <ScaleIcon />,
};

const LANE_LABELS: Record<PrismLane, string | Msg> = {
  easy: msg({ context: "worker difficulty lane" })`Easy`,
  medium: msg({ context: "worker difficulty lane" })`Medium`,
  hard: msg({ context: "worker difficulty lane" })`Hard`,
  ui: msg({ context: "worker lane for user interface work" })`UI`,
};

/** The role's primary Color by model name, then how many fallbacks follow it. */
function colorSummary(colors: readonly Color[], providers: readonly ColorProviderChoice[]) {
  const [primary, ...fallbacks] = colors;
  if (!primary) return null;
  const name = findColorChoice(providers, primary).model?.name ?? primary.model;
  return fallbacks.length > 0 ? `${name} +${fallbacks.length}` : name;
}

function RoleItem({
  role,
  open,
  onOpenChange,
  summary,
  children,
}: {
  role: PageRole;
  open: boolean;
  onOpenChange: (open: boolean) => void;
  summary: string | null;
  children: ReactNode;
}) {
  return (
    <Collapsible open={open} onOpenChange={onOpenChange} render={<div id={`prism-${role}`} />}>
      <div className={cn("transition-colors", open ? "bg-muted/45" : "hover:bg-muted/25")}>
        <CollapsibleTrigger className="flex min-h-18 w-full items-start gap-3 px-3 py-3 text-left outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring sm:px-4">
          <span className="mt-0.5 flex size-4 shrink-0 text-muted-foreground [&_svg]:size-4">
            {ROLE_ICONS[role]}
          </span>
          <span className="min-w-0 flex-1">
            <span className="block truncate text-sm font-medium text-foreground">
              {PRISM_ROLE_LABELS[role]}
            </span>
            <span className="mt-0.5 line-clamp-2 text-xs leading-normal text-muted-foreground/80">
              {PRISM_ROLE_DESCRIPTIONS[role]}
            </span>
          </span>
          {summary ? (
            <span className="mt-0.5 max-w-[40%] shrink-0 truncate text-xs text-muted-foreground">
              {summary}
            </span>
          ) : null}
          <ChevronRightIcon
            aria-hidden
            className={cn(
              "mt-0.5 size-4 shrink-0 text-muted-foreground transition-transform duration-150 motion-reduce:transition-none",
              open && "rotate-90",
            )}
          />
        </CollapsibleTrigger>
      </div>
      <CollapsiblePanel>
        <div className="space-y-4 border-t border-border/50 p-3 sm:p-4">{children}</div>
      </CollapsiblePanel>
    </Collapsible>
  );
}

/** Run N starts the role's first N Colors that can start as one Run group. */
function RunControl({
  run,
  colors,
  disabled,
  save,
}: {
  run: number;
  colors: number;
  disabled: boolean;
  save: (run: number) => void;
}) {
  const gt = useGT();
  const choices = Array.from({ length: Math.max(colors, run, 1) }, (_, index) => index + 1);
  return (
    <div className="flex flex-wrap items-center gap-3">
      <div className="min-w-0 flex-1">
        <p className="text-sm font-medium">
          <T context="noun, how many Colors one delegation starts together">Run</T>
        </p>
        <p className="text-xs text-muted-foreground">
          <T>
            Colors one delegation starts together. Above 1 they share the caller's checkout and wake
            it once when all finish.
          </T>
        </p>
      </div>
      <ToggleGroup
        aria-label={gt({ context: "noun, how many Colors one delegation starts together" })`Run`}
        variant="segmented"
        value={[String(run)]}
        disabled={disabled}
        onValueChange={(next) => {
          const chosen = Number(next[0]);
          if (Number.isInteger(chosen) && chosen >= 1 && chosen !== run) save(chosen);
        }}
      >
        {choices.map((choice) => (
          <Toggle key={choice} value={String(choice)}>
            {choice}
          </Toggle>
        ))}
      </ToggleGroup>
    </div>
  );
}

export function PrismSettings() {
  const gt = useGT();
  const resolve = useMessages();
  const { scope, target, targets, environments } = useSettingsScope();
  const settings = useScopedSettings();
  const { pendingWrite, saveError, setSaveError, savePlan, saveRole } = usePrismSettingsSave();
  const [openRole, setOpenRole] = useState<PageRole | null>(null);
  const [workerLane, setWorkerLane] = useState<PrismLane>("medium");

  const providersByEnvironment = useEnvironmentProviders();
  const providers =
    (target && providersByEnvironment.get(target.environmentId)) ?? EMPTY_SERVER_PROVIDERS;
  const entries = applyProviderInstanceSettings(
    deriveProviderInstanceEntries(providers),
    settings,
    target?.projectId ?? null,
  );
  const options = getCustomModelOptionsByInstance(settings, providers);
  const disabledReason = useScopedModelDisabledReason(settings, entries);
  const providerChoices = colorProviderChoices(entries, options, disabledReason, resolve);
  return (
    <SettingsPageContainer width="wide" className="gap-8">
      <SettingsSection
        id="prism-roles"
        title={gt`Prism (Model Router)`}
        titleAction={<ChromeriaFeatureMark />}
        variant="plain"
        headerAction={
          <span className="flex items-center gap-2">
            {pendingWrite && (
              <span role="status" className="text-xs text-muted-foreground">
                <T>Saving…</T>
              </span>
            )}
            <Button
              size="xs"
              variant="ghost-muted"
              disabled={!target || pendingWrite !== null}
              onClick={() => {
                void savePlan(planPrismRolesReset(scope, environments), {
                  kind: "inherit",
                }).catch((cause: unknown) =>
                  setSaveError(
                    cause instanceof Error ? cause.message : gt`Could not reset role settings.`,
                  ),
                );
              }}
            >
              {scope.kind === "project" || scope.kind === "checkout"
                ? gt`Use environment role settings`
                : gt`Reset role settings`}
            </Button>
          </span>
        }
      >
        <p className="px-3 text-sm text-muted-foreground sm:px-4">
          <T>
            The first Color in a list is primary; the rest are fallbacks. Only providers and models
            enabled in Providers for the selected scope are offered. Changes save automatically.
          </T>
        </p>
        {!target && (
          <p role="status" className="px-3 text-sm text-muted-foreground sm:px-4">
            <T>Connect an environment to edit Prism preferences.</T>
          </p>
        )}
        {saveError && (
          <p role="alert" className="px-3 text-sm text-destructive sm:px-4">
            {saveError}
          </p>
        )}
        <SettingsGroup className="overflow-hidden">
          {PAGE_ROLES.map((role) => (
            <RoleItem
              key={role}
              role={role}
              open={openRole === role}
              onOpenChange={(open) => setOpenRole(open ? role : null)}
              summary={colorSummary(
                role === "worker"
                  ? settings.prismRoles.worker.lanes[workerLane]
                  : settings.prismRoles[role].models,
                providerChoices,
              )}
            >
              {role === "worker" ? (
                <>
                  <ToggleGroup
                    aria-label={gt`Worker lanes`}
                    variant="segmented"
                    value={[workerLane]}
                    onValueChange={(next) => {
                      const lane = PrismLane.literals.find((candidate) => candidate === next[0]);
                      if (lane) setWorkerLane(lane);
                    }}
                  >
                    {PrismLane.literals.map((lane) => (
                      <Toggle key={lane} value={lane}>
                        {resolve(LANE_LABELS[lane])}
                      </Toggle>
                    ))}
                  </ToggleGroup>
                  <ColorList
                    key={workerLane}
                    title={gt`Worker ${{ lane: workerLane }}`}
                    saved={settings.prismRoles.worker.lanes[workerLane]}
                    providers={providerChoices}
                    disabled={!target}
                    saving={pendingWrite !== null}
                    mixed={targets.some(
                      (candidate) =>
                        JSON.stringify(candidate.settings.prismRoles.worker.lanes[workerLane]) !==
                        JSON.stringify(settings.prismRoles.worker.lanes[workerLane]),
                    )}
                    save={(models) =>
                      saveRole({ kind: "lane", role: "worker", lane: workerLane, models })
                    }
                  />
                </>
              ) : (
                <ColorList
                  title={PRISM_ROLE_LABELS[role]}
                  saved={settings.prismRoles[role].models}
                  providers={providerChoices}
                  disabled={!target}
                  saving={pendingWrite !== null}
                  mixed={targets.some(
                    (candidate) =>
                      JSON.stringify(candidate.settings.prismRoles[role].models) !==
                      JSON.stringify(settings.prismRoles[role].models),
                  )}
                  save={(models) => saveRole({ kind: "models", role, models })}
                />
              )}
              {isPrismRunGroupRole(role) && (
                <RunControl
                  run={settings.prismRoles[role].run}
                  colors={settings.prismRoles[role].models.length}
                  disabled={!target || pendingWrite !== null}
                  save={(run) => saveRole({ kind: "run", role, run })}
                />
              )}
            </RoleItem>
          ))}
        </SettingsGroup>
      </SettingsSection>
    </SettingsPageContainer>
  );
}
