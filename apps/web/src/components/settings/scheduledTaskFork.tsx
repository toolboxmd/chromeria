import { isServerConfigPending } from "@t3tools/client-runtime/state/shared-settings";
import { useAtom, useAtomValue } from "@effect/atom-react";
import { connectionStatusTitle } from "@t3tools/client-runtime/connection";
import {
  forkTaskSummary,
  isScheduledTaskHistory,
  prismLaneLabel,
  prismRoleLabel,
  prismRoleName,
  withPrismRole,
  type ScheduledTaskFrequency,
  type ScheduledTaskListEntry,
  scheduledTaskEntryKey,
  scheduledTaskFrequencyGroups,
  scheduledTaskSections,
  uniqueMachineLabels,
} from "@t3tools/client-runtime/scheduled-task-fork";
import type { EnvironmentId, ScheduledTaskId } from "@t3tools/contracts/baseSchemas";
import { DEFAULT_PRISM_LANE, PrismLane, PrismRole } from "@t3tools/contracts/prism";
import type { ScheduledTask, ScheduledTaskUpsertSchedule } from "@t3tools/contracts/scheduledTask";
import {
  isForkScheduledTaskSchedule,
  type ScheduledTaskPrismRole,
} from "@t3tools/contracts/scheduledTaskChecks";
import { resolveEnvironmentMachineKind } from "@t3tools/contracts/server";
import { DEFAULT_SCHEDULED_TASK_PRISM_ROLE } from "@t3tools/client-runtime/scheduled-task-fork";
import * as Schema from "effect/Schema";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import { msg, T, useGT, useMessages, Var } from "gt-react";
import { BotIcon, TerminalIcon } from "lucide-react";
import { Fragment, type ReactNode, useEffect, useState } from "react";

import { useNowMinute } from "../../hooks/useNowMinute";
import { useClientSettings } from "../../hooks/useSettings";
import { environmentAtomList, environmentIdsKey } from "../../state/environmentAtomList";
import type { EnvironmentPresentation } from "../../state/environments";
import { formatEnvironmentQueryError, useEnvironmentQuery } from "../../state/query";
import { ChromeriaFeatureMark } from "../ChromeriaFeatureMark";
import { EnvironmentMachineIcon } from "../EnvironmentMachineIcon";
import { serverEnvironment } from "../../state/server";
import { Badge } from "../ui/badge";
import { Button } from "../ui/button";
import { CollapsibleSectionHeader } from "../ui/collapsible-section-header";
import { Input } from "../ui/input";
import { Label } from "../ui/label";
import { Select, SelectItem, SelectPopup, SelectTrigger, SelectValue } from "../ui/select";
import { Skeleton } from "../ui/skeleton";
import { Toggle as DayToggleBase } from "../ui/toggle";
import { Toggle, ToggleGroup } from "../ui/toggle-group";
import { Tooltip, TooltipPopup, TooltipTrigger } from "../ui/tooltip";
import { MONTH_DAYS, type FixedTimeForkDraft } from "./scheduledTaskFork.logic";
import { matchesScheduledTaskScope, scheduleLabel } from "./scheduledTasksSettings.logic";
import { environmentTransportLabel } from "./EnvironmentRow";
import { SettingsGroup } from "./SettingsGroup";
import { useSettingsScope } from "./SettingsScopeContext";
import { settingsScopeEnvironmentLabel } from "./settingsScopeAxis";
import { SettingsRow } from "./settingsLayout";
import { AbandonReportAction } from "./spectrumReportAction";

/**
 * Fork: the web scheduled task screens' view of
 * one-shot triggers, fixed_time's fork fields, outcome checks and command tasks.
 * fixed_time's fields are edited here; the rest only through agent tools.
 */
export interface ScheduledTaskListRow extends ScheduledTaskListEntry {
  readonly environmentId: EnvironmentId;
  readonly timeZone: string | undefined;
  /** The title with its machine, for labels that must tell same-named tasks apart. */
  readonly name: string;
  /** Kind, machine and project, shown first on the row. */
  readonly origin: ReactNode;
}

const scheduledTasksListAtom = environmentAtomList("web-scheduled-tasks-list", (environmentId) =>
  serverEnvironment.scheduledTasksLive({ environmentId, input: {} }),
);

/**
 * A link into History, carried across the remount Settings does when the editor closes and the
 * link leaves the URL. The next mount without a link takes it once; leaving the page drops it.
 */
const pendingHistoryLinkAtom = Atom.make<string | null>(null).pipe(
  Atom.keepAlive,
  Atom.withLabel("web-scheduled-tasks-pending-history-link"),
);

const SCOPE_SUMMARY_TEMPLATES = {
  notConnected: (environments: string) => msg`Not connected: ${{ environments }}`,
  loading: (environments: string) => msg`Loading scheduled tasks on ${{ environments }}`,
  failed: (environments: string) => msg`Could not load scheduled tasks: ${{ environments }}`,
  empty: (environments: string) => msg`No tasks on ${{ environments }}`,
} as const;

/**
 * Every connected environment's tasks as one list: upcoming one-time tasks, recurring
 * tasks, then the one-time tasks that already ran, collapsed until asked for.
 */
const SKELETON_ROWS = [0, 1] as const;

function ScheduledTaskRowsSkeleton() {
  const gt = useGT();
  return (
    <div
      role="status"
      aria-label={gt`Loading scheduled tasks…`}
      className="divide-y divide-border/50"
    >
      {SKELETON_ROWS.map((row) => (
        <div
          key={row}
          aria-hidden
          className="flex items-center justify-between gap-3 px-3 py-3 sm:px-4"
        >
          <div className="min-w-0 flex-1 space-y-2">
            <Skeleton shape="pill" className="h-4 w-40" />
            <Skeleton shape="pill" className="h-3 w-full max-w-sm" />
            <Skeleton shape="pill" className="h-3 w-48" />
          </div>
          <div className="flex shrink-0 items-center gap-2">
            <Skeleton shape="pill" className="h-5 w-9" />
            <Skeleton className="size-7" />
          </div>
        </div>
      ))}
    </div>
  );
}

export function ScheduledTaskList({
  environmentId,
  taskId,
  renderRow,
  emptyState,
}: {
  readonly environmentId: EnvironmentId | undefined;
  readonly taskId: ScheduledTaskId | undefined;
  readonly renderRow: (row: ScheduledTaskListRow) => ReactNode;
  /** Shown instead of the no-match row when no machine has any task, whatever the selection. */
  readonly emptyState?: ReactNode;
}) {
  const messages = useMessages();
  const gt = useGT();
  const { scope, environments, groups } = useSettingsScope();
  const now = Date.parse(`${useNowMinute()}:00.000Z`);
  const [failingOnly, setFailingOnly] = useState(false);
  const [pendingHistoryLink, setPendingHistoryLink] = useAtom(pendingHistoryLinkAtom);
  const [historyOpen, setHistoryOpen] = useState(() => pendingHistoryLink !== null);
  const [shownLink, setShownLink] = useState<string | null>(null);
  const connectedIds = environments.flatMap((environment) =>
    environment.connection.phase === "connected" && environment.serverConfig !== null
      ? [environment.environmentId]
      : [],
  );
  const queries = useAtomValue(scheduledTasksListAtom(environmentIdsKey(connectedIds)));
  const states = environments.map((environment) => {
    const index = connectedIds.indexOf(environment.environmentId);
    const query = index < 0 ? null : queries[index]!;
    // A failed subscription can still hold its last list; its machine shows the error instead.
    const data =
      query === null || query._tag === "Failure" ? null : AsyncResult.getOrElse(query, () => null);
    return {
      environment,
      connected: index >= 0,
      timeZone: data?.timeZone,
      hasAnyTask: (data?.tasks.length ?? 0) > 0,
      tasks: data?.tasks.filter((task) =>
        matchesScheduledTaskScope(scope, environment.environmentId, task.projectId),
      ),
      error: query?._tag === "Failure" ? formatEnvironmentQueryError(query.cause, messages) : null,
    };
  });
  const entries = states.flatMap(({ environment, tasks, timeZone }) =>
    (tasks ?? []).map((task) => ({
      environmentId: environment.environmentId,
      task,
      timeZone,
      environment,
    })),
  );
  const machineLabels = uniqueMachineLabels(
    environments.map((environment) => ({
      environmentId: environment.environmentId,
      label: settingsScopeEnvironmentLabel(environment, environments),
      detail: () => environmentTransportLabel(environment, null, messages),
    })),
  );
  const linkedState = states.find((state) => state.environment.environmentId === environmentId);
  const linkedTask = linkedState?.tasks?.find((task) => task.id === taskId);
  const linkedKey =
    linkedTask && environmentId !== undefined
      ? scheduledTaskEntryKey({ environmentId, task: linkedTask })
      : null;
  const historyLink =
    linkedTask !== undefined && isScheduledTaskHistory(linkedTask, now) ? linkedKey : null;
  // A newly loaded link shows its row: History opens and Failing stops hiding it, then the
  // user owns both.
  if (linkedKey !== shownLink) {
    setShownLink(linkedKey);
    if (historyLink !== null) setHistoryOpen(true);
    if (linkedTask !== undefined && linkedTask.lastRunStatus !== "failed") setFailingOnly(false);
  }
  const anyFailing = entries.some((entry) => entry.task.lastRunStatus === "failed");
  // The chip hides once nothing fails, so its selection must not wait for the next failure.
  if (failingOnly && !anyFailing) setFailingOnly(false);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- Carries a URL link into History across the remount that drops it, in a store outside this component.
  useEffect(() => {
    if (historyLink !== null) setPendingHistoryLink(historyLink);
    else if (taskId === undefined) setPendingHistoryLink(null);
  }, [historyLink, taskId, setPendingHistoryLink]);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- Leaving the page drops a carried link, so a later visit starts with History closed.
  useEffect(
    () => () => {
      if (window.location.pathname !== "/scheduled-tasks") setPendingHistoryLink(null);
    },
    [setPendingHistoryLink],
  );
  const sections = scheduledTaskSections(entries, {
    now,
    failingOnly: failingOnly && anyFailing,
  });

  const frequencyGroups = scheduledTaskFrequencyGroups(sections);
  const frequencyTitles: Record<ScheduledTaskFrequency, string> = {
    minutes: gt({ context: "scheduled tasks section" })`Every few minutes`,
    hourly: gt({ context: "scheduled tasks section" })`Hourly`,
    daily: gt({ context: "scheduled tasks section" })`Daily`,
    weekly: gt({ context: "scheduled tasks section" })`Weekly`,
    monthly: gt({ context: "scheduled tasks section" })`Monthly or rarer`,
    once: gt({ context: "scheduled tasks section" })`One time`,
    webhook: gt({ context: "scheduled tasks section" })`On a webhook`,
  };

  const loaded = states.filter((state) => state.connected && state.error === null && state.tasks);
  const populated = loaded.some((state) => state.tasks && state.tasks.length > 0);
  const loading = states.some(
    (state) =>
      isServerConfigPending(state.environment) ||
      (state.connected && state.error === null && !state.tasks),
  );
  // Until one machine has tasks to show, rows stand in for the list instead of a status line.
  const placeholder = loading && !populated;
  const summaries: Record<keyof typeof SCOPE_SUMMARY_TEMPLATES, string[]> = {
    notConnected: [],
    loading: [],
    failed: [],
    empty: [],
  };
  for (const { environment, connected, tasks, error } of states) {
    const label = machineLabels.get(environment.environmentId) ?? environment.label;
    if (isServerConfigPending(environment)) {
      if (!placeholder) summaries.loading.push(label);
    } else if (!connected) {
      summaries.notConnected.push(
        `${label} (${connectionStatusTitle(environment.connection, messages)})`,
      );
    } else if (error !== null) {
      summaries.failed.push(`${label}: ${error}`);
    } else if (!tasks) {
      if (!placeholder) summaries.loading.push(label);
    } else if (tasks.length === 0 && populated && environments.length > 1) {
      summaries.empty.push(label);
    }
  }

  const row = (entry: (typeof entries)[number]) => (
    <Fragment key={scheduledTaskEntryKey(entry)}>
      {renderRow({
        environmentId: entry.environmentId,
        task: entry.task,
        timeZone: entry.timeZone,
        name: `${entry.task.title} · ${machineLabels.get(entry.environmentId) ?? entry.environment.label}`,
        origin: (
          <ScheduledTaskOrigin
            task={entry.task}
            environment={entry.environment}
            machine={machineLabels.get(entry.environmentId) ?? entry.environment.label}
            project={
              groups.find((group) =>
                // Refs keep every registration of a grouped checkout, members only the newest.
                group.memberProjectRefs.some(
                  (ref) =>
                    ref.environmentId === entry.environmentId &&
                    ref.projectId === entry.task.projectId,
                ),
              )?.displayName
            }
          />
        ),
      })}
    </Fragment>
  );

  return (
    <div className="space-y-4">
      {Object.entries(summaries).map(([key, labels]) => {
        if (labels.length === 0) return null;
        const summary = messages(
          SCOPE_SUMMARY_TEMPLATES[key as keyof typeof summaries](labels.join(", ")),
        );
        return (
          <Tooltip key={key}>
            <TooltipTrigger
              render={<p className="truncate px-1 text-xs text-muted-foreground" role="status" />}
            >
              {summary}
            </TooltipTrigger>
            <TooltipPopup>{summary}</TooltipPopup>
          </Tooltip>
        );
      })}
      {sections.failing > 0 ? (
        <DayToggleBase
          variant="outline"
          size="sm"
          pressed={failingOnly}
          onPressedChange={setFailingOnly}
        >
          <T>
            Failing · <Var>{sections.failing}</Var>
          </T>
        </DayToggleBase>
      ) : null}
      {taskId && linkedState?.tasks && linkedState.error === null && !linkedTask ? (
        <SettingsGroup>
          <SettingsRow
            title={gt`Task unavailable`}
            description={gt`This task was deleted or belongs to a different project. Check your project filter.`}
            role="status"
          />
        </SettingsGroup>
      ) : null}
      {placeholder ? <ScheduledTaskRowsSkeleton /> : null}
      {entries.length === 0 &&
      loaded.length > 0 &&
      !loading &&
      emptyState !== undefined &&
      !loaded.some((state) => state.hasAnyTask) ? (
        emptyState
      ) : entries.length === 0 && loaded.length > 0 && !loading ? (
        <SettingsGroup>
          <SettingsRow
            title={gt`No scheduled tasks`}
            description={gt`No tasks match this environment and project selection.`}
          />
        </SettingsGroup>
      ) : null}
      {frequencyGroups.groups.map((group) => (
        <ScheduledTaskListSection key={group.frequency} title={frequencyTitles[group.frequency]}>
          {group.entries.map(row)}
        </ScheduledTaskListSection>
      ))}
      {frequencyGroups.paused.length > 0 ? (
        <ScheduledTaskListSection title={gt({ context: "scheduled tasks section" })`Paused`}>
          {frequencyGroups.paused.map(row)}
        </ScheduledTaskListSection>
      ) : null}
      {sections.history.length > 0 ? (
        <div className="space-y-1">
          <CollapsibleSectionHeader
            expanded={historyOpen}
            tone="emphasized"
            onClick={() => setHistoryOpen(!historyOpen)}
            accessory={
              <span className="text-xs text-muted-foreground">
                {sections.historyFailing > 0
                  ? gt`${{ count: sections.history.length }} · ${{ failed: sections.historyFailing }} failed`
                  : sections.history.length}
              </span>
            }
          >
            {gt({ context: "scheduled tasks section of one-time tasks that ran" })`History`}
          </CollapsibleSectionHeader>
          {/* Hundreds of spent one-time tasks would mount here, so they wait to be opened. */}
          {historyOpen ? <SettingsGroup>{sections.history.map(row)}</SettingsGroup> : null}
        </div>
      ) : null}
    </div>
  );
}

function ScheduledTaskListSection({
  title,
  children,
}: {
  readonly title: string;
  readonly children: ReactNode;
}) {
  return (
    <section className="space-y-1" aria-label={title}>
      <h3 className="px-2 text-xs font-medium text-muted-foreground">{title}</h3>
      <SettingsGroup>{children}</SettingsGroup>
    </section>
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
  const kind = command ? gt`Shell command task` : gt`Agent task`;
  return (
    <span className="inline-flex min-w-0 items-center gap-1.5">
      {command ? (
        <TerminalIcon className="size-3.5 shrink-0" aria-label={kind} role="img" />
      ) : (
        <BotIcon className="size-3.5 shrink-0" aria-label={kind} role="img" />
      )}
      <EnvironmentMachineIcon
        kind={resolveEnvironmentMachineKind(environment.serverConfig)}
        className="size-3.5 shrink-0"
      />
      <span className="truncate">
        {project === undefined ? machine : `${machine} · ${project}`}
      </span>
    </span>
  );
}

/** A fork task's one-line state: its check verdict or its command's last result. */
export function ForkTaskSummary({
  environmentId,
  task,
}: {
  readonly environmentId: EnvironmentId;
  readonly task: ScheduledTask;
}) {
  const messages = useMessages();
  const summary = forkTaskSummary(task);
  const prismRole =
    task.prismRole !== undefined && task.command === undefined
      ? prismRoleLabel(task.prismRole, messages)
      : null;
  if (summary === null && prismRole === null && !isForkScheduledTaskSchedule(task.schedule))
    return null;
  const run = task.command?.run;
  return (
    <>
      <span className="inline-flex items-center gap-1.5">
        <ChromeriaFeatureMark />
        {prismRole === null ? null : <Badge variant="outline">{prismRole}</Badge>}
        {summary === null ? null : <span>{summary}</span>}
      </span>
      <AbandonReportAction environmentId={environmentId} task={task} />
      {run === null || run === undefined ? null : (
        <CommandOutputToggle
          environmentId={environmentId}
          taskId={task.id}
          runKey={`${run.id}:${run.endedAt ?? ""}`}
        />
      )}
    </>
  );
}

/** The live list leaves command output out, so it is fetched only when asked for. */
function CommandOutputToggle(props: {
  readonly environmentId: EnvironmentId;
  readonly taskId: ScheduledTask["id"];
  readonly runKey: string;
}) {
  const gt = useGT();
  const [open, setOpen] = useState(false);
  return (
    <>
      <Button variant="link" size="compact" onClick={() => setOpen((value) => !value)}>
        {open ? gt`Hide output` : gt`Show output`}
      </Button>
      {/* A new run remounts it, so it fetches the output again. */}
      {open ? (
        <CommandOutput
          key={props.runKey}
          environmentId={props.environmentId}
          taskId={props.taskId}
        />
      ) : null}
    </>
  );
}

function CommandOutput({
  environmentId,
  taskId,
}: {
  readonly environmentId: EnvironmentId;
  readonly taskId: ScheduledTask["id"];
}) {
  const query = useEnvironmentQuery(
    serverEnvironment.scheduledTasksList({ environmentId, input: {} }),
  );
  const { refresh } = query;
  // Fetched on opening.
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- Refresh persisted command output when its viewer mounts.
  useEffect(() => {
    refresh();
  }, [refresh]);
  if (query.error !== null)
    return (
      <span className="text-destructive">
        <T>
          Could not load the output: <Var>{query.error}</Var>
        </T>{" "}
        <Button variant="link" size="compact" onClick={refresh}>
          <T>Retry</T>
        </Button>
      </span>
    );
  // While fetching, the query still holds the previous result: never show it as this run's.
  if (query.isPending || query.data === null)
    return (
      <span className="text-muted-foreground">
        <T>Loading output…</T>
      </span>
    );
  const output = query.data.tasks.find((entry) => entry.id === taskId)?.command?.run?.output;
  return output === undefined || output === "" ? (
    <span className="text-muted-foreground">
      <T>No output was kept for this run.</T>
    </span>
  ) : (
    <pre className="w-full max-h-64 overflow-auto whitespace-pre-wrap text-xs">{output}</pre>
  );
}

/** A fork trigger shown beside the disabled schedule picker, which cannot express it. */
export function PreservedScheduleNote({
  schedule,
}: {
  readonly schedule: ScheduledTaskUpsertSchedule | null;
}) {
  const timestampFormat = useClientSettings((settings) => settings.timestampFormat);
  return schedule === null || !isForkScheduledTaskSchedule(schedule) ? null : (
    <span className="inline-flex items-center gap-1.5 text-sm text-muted-foreground">
      <ChromeriaFeatureMark />
      <span>
        <T>
          <Var>{scheduleLabel(schedule, timestampFormat)}</Var> · change it through an agent
        </T>
      </span>
    </span>
  );
}

/** fixed_time's fork fields under upstream's time and weekdays. */
export function FixedTimeForkFields({
  draft,
  serverTimeZone,
  onChange,
}: {
  readonly draft: FixedTimeForkDraft;
  readonly serverTimeZone: string | undefined;
  readonly onChange: (draft: FixedTimeForkDraft) => void;
}) {
  const gt = useGT();
  return (
    <div className="w-full space-y-3">
      <div className="flex flex-wrap items-center gap-3">
        <ChromeriaFeatureMark />
        <div className="flex items-center gap-2">
          <Label htmlFor="scheduled-task-time-zone-name">
            <T>Time zone</T>
          </Label>
          <Input
            id="scheduled-task-time-zone-name"
            nativeInput
            className="w-44"
            placeholder={serverTimeZone ?? gt`Server's zone`}
            value={draft.timeZone}
            onChange={(event) => onChange({ ...draft, timeZone: event.target.value })}
          />
        </div>
        <div className="flex items-center gap-2">
          <Label htmlFor="scheduled-task-extra-times">
            <T context="label before extra run times">Also at</T>
          </Label>
          <Input
            id="scheduled-task-extra-times"
            nativeInput
            className="w-40"
            placeholder="13:00, 18:00"
            value={draft.extraTimes}
            onChange={(event) => onChange({ ...draft, extraTimes: event.target.value })}
          />
        </div>
        <div className="flex items-center gap-2">
          <Label htmlFor="scheduled-task-spread">
            <T context="label before a number of minutes to spread run times over">Spread up to</T>
          </Label>
          <Input
            type="number"
            id="scheduled-task-spread"
            nativeInput
            min={0}
            max={720}
            className="w-20"
            value={draft.windowMinutes}
            onChange={(event) => onChange({ ...draft, windowMinutes: event.target.value })}
          />
          <span className="text-xs text-muted-foreground">
            <T context="abbreviation for minutes">min</T>
          </span>
        </div>
      </div>
      <div className="flex flex-wrap items-center gap-3">
        <ToggleGroup
          variant="outline"
          size="sm"
          aria-label={gt({ context: "which days a scheduled task runs" })`Run on`}
          value={[draft.dayMode]}
          onValueChange={(values) => {
            const mode = values[0];
            if (mode === "week" || mode === "month") onChange({ ...draft, dayMode: mode });
          }}
        >
          <Toggle value="week">
            <T>Days of the week</T>
          </Toggle>
          <Toggle value="month">
            <T>Days of the month</T>
          </Toggle>
        </ToggleGroup>
        {draft.dayMode === "month" ? (
          <div
            role="group"
            aria-label={gt`Days of the month`}
            className="grid w-fit grid-cols-7 gap-1"
          >
            {MONTH_DAYS.map((day) => (
              <DayToggle
                key={day}
                day={day}
                pressed={draft.monthDays.has(day)}
                onPressedChange={(pressed) => {
                  const monthDays = new Set(draft.monthDays);
                  if (pressed) monthDays.add(day);
                  else monthDays.delete(day);
                  onChange({ ...draft, monthDays });
                }}
              />
            ))}
          </div>
        ) : null}
      </div>
      {draft.dayMode === "month" ? (
        <p className="text-xs text-muted-foreground">
          <T>A month without a chosen day, such as the 31st in April, runs on its last day.</T>
        </p>
      ) : null}
    </div>
  );
}

function DayToggle(props: {
  readonly day: number;
  readonly pressed: boolean;
  readonly onPressedChange: (pressed: boolean) => void;
}) {
  const gt = useGT();
  return (
    <DayToggleBase
      variant="outline"
      size="sm"
      aria-label={props.day === 31 ? gt`Day 31 or the last day` : gt`Day ${{ day: props.day }}`}
      pressed={props.pressed}
      onPressedChange={props.onPressedChange}
    >
      {props.day}
    </DayToggleBase>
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
 * model picker below it. Switching back to Prism restores the last role chosen here.
 */
export function PrismModelChoice({
  prismRole,
  disabled,
  onChange,
}: {
  readonly prismRole: ScheduledTaskPrismRole | null;
  readonly disabled: boolean;
  readonly onChange: (prismRole: ScheduledTaskPrismRole | null) => void;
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
  return (
    <div className="space-y-2">
      <div className="flex flex-wrap items-center gap-1.5">
        <ToggleGroup
          variant="outline"
          size="sm"
          aria-label={gt`Model choice`}
          disabled={disabled}
          value={[prismRole === null ? "fixed" : "prism"]}
          onValueChange={(values) => {
            if (values[0] === "prism" && prismRole === null) onChange(lastPrismRole);
            if (values[0] === "fixed" && prismRole !== null) onChange(null);
          }}
        >
          <Toggle value="prism">
            <ChromeriaFeatureMark />
            {PRISM}
          </Toggle>
          <Toggle value="fixed">
            <T>Fixed model</T>
          </Toggle>
        </ToggleGroup>
        {prismRole === null ? null : (
          <>
            <Select
              value={prismRole.role}
              disabled={disabled}
              onValueChange={(role) => {
                if (isPrismRole(role)) choose(withPrismRole(prismRole, role));
              }}
            >
              <SelectTrigger size="sm" aria-label={gt`Prism role`}>
                <SelectValue>{prismRoleName(prismRole.role, messages)}</SelectValue>
              </SelectTrigger>
              <SelectPopup>
                {PrismRole.literals.map((role) => (
                  <SelectItem key={role} value={role}>
                    {prismRoleName(role, messages)}
                  </SelectItem>
                ))}
              </SelectPopup>
            </Select>
            {prismRole.role === "worker" ? (
              <Select
                value={prismRole.lane ?? DEFAULT_PRISM_LANE}
                disabled={disabled}
                onValueChange={(lane) => {
                  if (isPrismLane(lane)) choose({ role: "worker", lane });
                }}
              >
                <SelectTrigger size="sm" aria-label={gt`Worker lane`}>
                  <SelectValue>
                    {prismLaneLabel(prismRole.lane ?? DEFAULT_PRISM_LANE, messages)}
                  </SelectValue>
                </SelectTrigger>
                <SelectPopup>
                  {PrismLane.literals.map((lane) => (
                    <SelectItem key={lane} value={lane}>
                      {prismLaneLabel(lane, messages)}
                    </SelectItem>
                  ))}
                </SelectPopup>
              </Select>
            ) : null}
          </>
        )}
      </div>
      {prismRole === null ? null : (
        <p className="text-xs text-muted-foreground">
          {fallsBackWhenEmpty(prismRole)
            ? gt`Prism picks each run's model from this role's kit, or the environment's default model while the kit is empty.`
            : gt`Prism picks each run's model from this role's kit. Runs fail while the kit is empty.`}
        </p>
      )}
    </div>
  );
}
