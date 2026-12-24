import { useAtomValue } from "@effect/atom-react";
import { connectionStatusTitle } from "@t3tools/client-runtime/connection";
import {
  DEFAULT_SCHEDULED_TASK_PRISM_ROLE,
  forkScheduleLabel,
  forkTaskSummary,
  prismLaneLabel,
  prismRoleLabel,
  prismRoleName,
  withPrismRole,
  scheduledTaskEntryKey,
  scheduledTaskSections,
  uniqueMachineLabels,
} from "@t3tools/client-runtime/scheduled-task-fork";
import type { EnvironmentId, ProjectId } from "@t3tools/contracts/baseSchemas";
import { DEFAULT_PRISM_LANE, PrismLane, PrismRole } from "@t3tools/contracts/prism";
import type { ScheduledTask } from "@t3tools/contracts/scheduledTask";
import type {
  ScheduledTaskForkSchedule,
  ScheduledTaskPrismRole,
} from "@t3tools/contracts/scheduledTaskChecks";
import { resolveEnvironmentMachineKind } from "@t3tools/contracts/server";
import type { MenuAction } from "@react-native-menu/menu";
import * as Schema from "effect/Schema";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import { msg, T, useGT, useMessages, Var } from "gt-react-native";
import { type ComponentType, Fragment, type ReactNode, useState } from "react";
import { Platform, Pressable, Text, View } from "react-native";

import { EnvironmentMachineSymbol } from "../../components/EnvironmentMachineSymbol";
import { AppText } from "../../components/ui/AppText";
import { SymbolView } from "../../components/ui/AppSymbol";
import { SegmentedControl } from "../../components/ui/SegmentedControl";
import type { MessageResolver } from "../../i18n/messages";
import type { EnvironmentPresentation } from "../../state/environments";
import { formatEnvironmentQueryError } from "../../state/query";
import { serverEnvironment } from "../../state/server";
import { SettingsSection } from "./components/SettingsSection";
import { ScheduledTaskRuns } from "./ScheduledTaskRuns";

/**
 * Fork: the mobile scheduled task screens' view of
 * one-shot triggers, fixed_time's fork fields, outcome checks and command tasks, which are
 * read-only here, and a fresh thread's Prism role, which is edited here.
 */
export { forkScheduleLabel };
export { useAbandonReport } from "./spectrumReportAction";

/** A fork task's one-line state: its check verdict or its command's last result. */
export function ForkTaskSummaryText({ task }: { readonly task: ScheduledTask }) {
  const messages = useMessages();
  const parts = [
    task.prismRole !== undefined && task.command === undefined
      ? prismRoleLabel(task.prismRole, messages)
      : null,
    forkTaskSummary(task, messages),
  ].filter((part) => part !== null);
  return parts.length === 0 ? null : (
    <Text className="text-sm text-foreground-muted" numberOfLines={2}>
      {parts.join(" · ")}
    </Text>
  );
}

// A product name, so it stays English.
const PRISM = "Prism";
const isPrismRole = Schema.is(PrismRole);
const isPrismLane = Schema.is(PrismLane);

/** Restricted kits never fall back to the environment's default model. */
const fallsBackWhenEmpty = (prismRole: ScheduledTaskPrismRole) =>
  prismRole.role !== "writer" && !(prismRole.role === "worker" && prismRole.lane === "ui");

/**
 * A fresh-thread task's choice between a Prism role, which picks each run's model, and the fixed
 * model row below it. Switching back to Prism restores the last role chosen.
 */
export function PrismModelRows({
  prismRole,
  disabled,
  onChange,
  SelectRow,
}: {
  readonly prismRole: ScheduledTaskPrismRole | null;
  readonly disabled: boolean;
  readonly onChange: (prismRole: ScheduledTaskPrismRole | null) => void;
  readonly SelectRow: ComponentType<{
    readonly label: string;
    readonly value: string;
    readonly actions: MenuAction[];
    readonly onSelect: (id: string) => void;
    readonly borderTop?: boolean;
  }>;
}) {
  const gt = useGT();
  const messages = useMessages();
  const [lastPrismRole, setLastPrismRole] = useState(
    prismRole ?? DEFAULT_SCHEDULED_TASK_PRISM_ROLE,
  );
  const choose = (next: ScheduledTaskPrismRole) => {
    setLastPrismRole(next);
    onChange(next);
  };
  const lane = prismRole?.lane ?? DEFAULT_PRISM_LANE;
  return (
    <>
      <View className="border-t border-border-subtle px-4 py-3">
        <SegmentedControl
          variant="card"
          options={[
            { value: "prism", label: PRISM },
            { value: "fixed", label: gt`Fixed model` },
          ]}
          selected={prismRole === null ? "fixed" : "prism"}
          onSelect={(choice) => {
            if (disabled) return;
            if (choice === "prism" && prismRole === null) onChange(lastPrismRole);
            if (choice === "fixed" && prismRole !== null) onChange(null);
          }}
        />
      </View>
      {prismRole === null ? null : (
        <>
          <SelectRow
            label={gt`Prism role`}
            borderTop
            value={prismRoleName(prismRole.role, messages)}
            actions={
              disabled
                ? []
                : PrismRole.literals.map((role) => ({
                    id: role,
                    title: prismRoleName(role, messages),
                    state: role === prismRole.role ? "on" : undefined,
                  }))
            }
            onSelect={(role) => {
              if (isPrismRole(role)) choose(withPrismRole(prismRole, role));
            }}
          />
          {prismRole.role === "worker" ? (
            <SelectRow
              label={gt`Worker lane`}
              borderTop
              value={prismLaneLabel(lane, messages)}
              actions={
                disabled
                  ? []
                  : PrismLane.literals.map((option) => ({
                      id: option,
                      title: prismLaneLabel(option, messages),
                      state: option === lane ? "on" : undefined,
                    }))
              }
              onSelect={(option) => {
                if (isPrismLane(option)) choose({ role: "worker", lane: option });
              }}
            />
          ) : null}
          <Text className="px-4 pb-3 text-sm text-foreground-muted">
            {fallsBackWhenEmpty(prismRole)
              ? gt`Prism picks each run's model from this role's kit, or the environment's default model while the kit is empty.`
              : gt`Prism picks each run's model from this role's kit. Runs fail while the kit is empty.`}
          </Text>
        </>
      )}
    </>
  );
}

/** A fork trigger shown in place of the schedule picker, which it cannot express. */
export function PreservedScheduleText({
  schedule,
  formatTime,
}: {
  readonly schedule: ScheduledTaskForkSchedule | null;
  readonly formatTime: (timeOfDay: string) => string;
}) {
  const messages = useMessages();
  if (schedule === null) return null;
  const label = forkScheduleLabel(schedule, { formatTime }, messages);
  return (
    <Text className="px-4 py-3 text-base text-foreground-muted">
      {schedule.type === "fixed_time" ? (
        <T>
          <Var>{label}</Var> · change it on desktop or the web
        </T>
      ) : (
        <T>
          <Var>{label}</Var> · change it through an agent
        </T>
      )}
    </Text>
  );
}

/** Run now stays off while a run is reported running, including an unfinished checked run. */
export const runNowAction = (
  task: Pick<ScheduledTask, "lastRunStatus">,
  canOperate: boolean,
  resolve: MessageResolver,
) => ({
  id: "run",
  title: resolve(msg("Run now")),
  attributes: { disabled: !canOperate || task.lastRunStatus === "running" },
});

const scheduledTasksListAtom = Atom.family((key: string) =>
  Atom.make((get) =>
    key === ""
      ? []
      : (key.split("\n") as EnvironmentId[]).map((environmentId) =>
          get(serverEnvironment.scheduledTasksLive({ environmentId, input: {} })),
        ),
  ).pipe(Atom.withLabel(`mobile-scheduled-tasks-list:${key}`)),
);

export interface ScheduledTaskListRow {
  readonly environment: EnvironmentPresentation;
  readonly task: ScheduledTask;
  readonly timeZone: string | undefined;
  /** The machine's label, with its address when another selected machine shares the name. */
  readonly machine: string;
  /** False for a section's first row, which draws no divider. */
  readonly divided: boolean;
  /** Kind, machine and project, shown first on the row. */
  readonly origin: ReactNode;
}

const SCOPE_SUMMARY_TEMPLATES = {
  notConnected: (environments: string) => msg`Not connected: ${{ environments }}`,
  loading: (environments: string) => msg`Loading scheduled tasks on ${{ environments }}`,
  failed: (environments: string) => msg`Could not load scheduled tasks: ${{ environments }}`,
} as const;

function TaskExamples({
  environment,
  label,
  renderTemplates,
}: {
  readonly environment: EnvironmentPresentation;
  readonly label: string;
  readonly renderTemplates: (environment: EnvironmentPresentation) => ReactNode;
}) {
  const canOperate = useAtomValue(
    serverEnvironment.upsertScheduledTask.permissionAtom(environment.environmentId),
  );
  return canOperate ? (
    <SettingsSection title={label}>{renderTemplates(environment)}</SettingsSection>
  ) : null;
}

/**
 * Every selected environment's tasks as one list: upcoming one-time tasks, recurring
 * tasks, then the one-time tasks that already ran, collapsed until asked for.
 */
export function ScheduledTaskList({
  now,
  environments,
  disconnected,
  projectIds,
  projectName,
  renderTemplates,
  renderRow,
}: {
  readonly now: number;
  readonly environments: ReadonlyArray<EnvironmentPresentation>;
  readonly disconnected: ReadonlyArray<EnvironmentPresentation>;
  /** Null when no project is selected. */
  readonly projectIds: (environmentId: EnvironmentId) => ReadonlyArray<ProjectId> | null;
  readonly projectName: (environmentId: EnvironmentId, projectId: ProjectId) => string | undefined;
  readonly renderTemplates: (environment: EnvironmentPresentation) => ReactNode;
  readonly renderRow: (row: ScheduledTaskListRow) => ReactNode;
}) {
  const gt = useGT();
  const messages = useMessages();
  const [failingOnly, setFailingOnly] = useState(false);
  const [historyOpen, setHistoryOpen] = useState(false);
  const queries = useAtomValue(
    scheduledTasksListAtom(environments.map((entry) => entry.environmentId).join("\n")),
  );
  const states = environments.map((environment, index) => {
    const query = queries[index]!;
    // A failed subscription can still hold its last list; its machine shows the error instead.
    const data = query._tag === "Failure" ? null : AsyncResult.getOrElse(query, () => null);
    const selected = projectIds(environment.environmentId);
    return {
      environment,
      empty: data?.tasks.length === 0,
      timeZone: data?.timeZone,
      tasks: data?.tasks.filter((task) => selected === null || selected.includes(task.projectId)),
      error: query._tag === "Failure" ? formatEnvironmentQueryError(query.cause, messages) : null,
    };
  });
  const entries = states.flatMap(({ environment, tasks, timeZone }) =>
    (tasks ?? []).map((task) => ({
      environmentId: environment.environmentId,
      environment,
      task,
      timeZone,
    })),
  );
  const anyFailing = entries.some((entry) => entry.task.lastRunStatus === "failed");
  // The chip hides once nothing fails, so its selection must not wait for the next failure.
  if (failingOnly && !anyFailing) setFailingOnly(false);
  const sections = scheduledTaskSections(entries, {
    now,
    failingOnly: failingOnly && anyFailing,
  });
  const everyMachine = [...environments, ...disconnected];
  const machineLabels = uniqueMachineLabels(
    everyMachine.map((environment) => ({
      environmentId: environment.environmentId,
      label: environment.label,
      detail: () => environment.displayUrl ?? environment.environmentId,
    })),
  );
  const machineLabel = (environment: EnvironmentPresentation) =>
    machineLabels.get(environment.environmentId) ?? environment.label;
  const summaries = {
    notConnected: disconnected.map(
      (environment) =>
        `${machineLabel(environment)} (${connectionStatusTitle(environment.connection, messages)})`,
    ),
    loading: states.flatMap((state) =>
      state.error === null && !state.tasks ? [machineLabel(state.environment)] : [],
    ),
    failed: states.flatMap((state) =>
      state.error === null ? [] : [`${machineLabel(state.environment)}: ${state.error}`],
    ),
  };
  // Empty only once every selected machine answered; a loading, failed or offline one may hold tasks.
  const loaded =
    states.length > 0 &&
    disconnected.length === 0 &&
    states.every((state) => state.tasks !== undefined);

  const rows = (list: ReadonlyArray<(typeof entries)[number]>) =>
    list.map((entry, index) => (
      <Fragment key={scheduledTaskEntryKey(entry)}>
        {renderRow({
          environment: entry.environment,
          task: entry.task,
          timeZone: entry.timeZone,
          machine: machineLabel(entry.environment),
          divided: index > 0,
          origin: (
            <ScheduledTaskOrigin
              task={entry.task}
              environment={entry.environment}
              machine={machineLabel(entry.environment)}
              project={projectName(entry.environmentId, entry.task.projectId)}
            />
          ),
        })}
        <ScheduledTaskRuns environmentId={entry.environmentId} task={entry.task} />
      </Fragment>
    ));

  return (
    <View className="gap-5">
      {Object.entries(summaries).map(([key, labels]) =>
        labels.length === 0 ? null : (
          <AppText
            key={key}
            role="status"
            textRole="footnote"
            className="px-2 text-foreground-muted"
          >
            {messages(SCOPE_SUMMARY_TEMPLATES[key as keyof typeof summaries](labels.join(", ")))}
          </AppText>
        ),
      )}
      {sections.failing > 0 ? (
        <Pressable
          accessibilityRole="switch"
          accessibilityState={{ checked: failingOnly }}
          onPress={() => setFailingOnly((value) => !value)}
          className={
            failingOnly
              ? "self-start rounded-full border border-danger-foreground bg-danger px-3 py-1.5"
              : "self-start rounded-full border border-border px-3 py-1.5"
          }
        >
          <AppText textRole="footnote" className="text-danger-foreground">
            <T>
              Failing · <Var>{sections.failing}</Var>
            </T>
          </AppText>
        </Pressable>
      ) : null}
      {states.map(({ environment, empty }) =>
        empty ? (
          <TaskExamples
            key={environment.environmentId}
            environment={environment}
            label={machineLabel(environment)}
            renderTemplates={renderTemplates}
          />
        ) : null,
      )}
      {loaded && entries.length === 0 ? (
        <AppText className="px-2 text-base text-foreground-muted">
          {environments.some((entry) => projectIds(entry.environmentId) !== null)
            ? gt`No tasks in this project.`
            : gt`No scheduled tasks yet.`}
        </AppText>
      ) : null}
      {sections.upcoming.length > 0 ? (
        <SettingsSection title={gt({ context: "scheduled tasks section" })`Upcoming`}>
          {rows(sections.upcoming)}
        </SettingsSection>
      ) : null}
      {sections.recurring.length > 0 ? (
        <SettingsSection title={gt({ context: "scheduled tasks section" })`Recurring`}>
          {rows(sections.recurring)}
        </SettingsSection>
      ) : null}
      {sections.history.length > 0 ? (
        <View className="gap-2">
          <Pressable
            accessibilityRole="button"
            accessibilityState={{ expanded: historyOpen }}
            onPress={() => setHistoryOpen((value) => !value)}
            className="min-h-11 flex-row items-center gap-2 px-2 active:opacity-70"
          >
            <AppText textRole="footnote" className="flex-1 font-t3-medium text-foreground-muted">
              {gt({ context: "scheduled tasks section of one-time tasks that ran" })`History`}
            </AppText>
            <AppText textRole="footnote" className="text-foreground-muted">
              {sections.historyFailing > 0
                ? gt`${{ count: sections.history.length }} · ${{ failed: sections.historyFailing }} failed`
                : String(sections.history.length)}
            </AppText>
            <SymbolView
              name={historyOpen ? "chevron.down" : "chevron.right"}
              size={12}
              tintColorClassName="accent-foreground-muted"
              type="monochrome"
            />
          </Pressable>
          {/* Hundreds of spent one-time tasks would mount here, so they wait to be opened. */}
          {historyOpen ? <SettingsSection>{rows(sections.history)}</SettingsSection> : null}
        </View>
      ) : null}
    </View>
  );
}

/** What runs, on which machine, in which project. */
function ScheduledTaskOrigin({
  task,
  environment,
  machine,
  project,
}: {
  readonly task: ScheduledTask;
  readonly environment: EnvironmentPresentation;
  readonly machine: string;
  readonly project: string | undefined;
}) {
  const gt = useGT();
  const command = task.command !== undefined;
  return (
    <View className="flex-row items-center gap-1.5">
      <View accessible accessibilityLabel={command ? gt`Shell command task` : gt`Agent task`}>
        <SymbolView
          name={command ? "terminal" : "robot"}
          size={13}
          tintColorClassName="accent-foreground-muted"
          type="monochrome"
        />
      </View>
      <EnvironmentMachineSymbol
        kind={resolveEnvironmentMachineKind(environment.serverConfig)}
        size={13}
        tintColorClassName={
          Platform.OS === "android" ? "accent-primary" : "accent-foreground-muted"
        }
      />
      <AppText className="shrink text-sm text-foreground-muted" numberOfLines={1}>
        {machine}
      </AppText>
      {project === undefined ? null : (
        <AppText className="shrink text-sm text-foreground-muted" numberOfLines={1}>
          · {project}
        </AppText>
      )}
    </View>
  );
}
