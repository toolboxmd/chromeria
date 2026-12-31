// Fork: header crumbs for a child thread (toolboxmd/chromeria#201, ported from v1 #18).
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import { threadKey } from "@t3tools/client-runtime/state/entities";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { Link, useNavigate } from "@tanstack/react-router";
import { useGT, plural, part } from "gt-react";
import { ChevronsUpDownIcon } from "lucide-react";
import { useAtomValue } from "@effect/atom-react";

import { contextMenuSourceOf } from "~/contextMenuSource";
import { useThreadActionMenu } from "~/hooks/useThreadActionMenu";
import { useHiddenThreadKeys, useThreadShell, useVisibleThreadShells } from "~/state/entities";
import { Button } from "../ui/button";
import { Menu, MenuItem, MenuItemLabel, MenuPopup, MenuTrigger } from "../ui/menu";
import {
  WorkspaceBreadcrumbItem,
  WorkspaceBreadcrumbSeparator,
  WorkspaceBreadcrumbText,
} from "../WorkspaceBreadcrumb";
import { canShareWithGuestAtom } from "./guestShareAvailability";
import { childParentThreadId, siblingThreads } from "./threadParentCrumbs.logic";

/**
 * The parent title links back to the parent, and a compact menu switches
 * between siblings. Renders nothing for threads the user started.
 */
export function ThreadParentCrumbs({
  environmentId,
  threadId,
}: {
  environmentId: EnvironmentId;
  threadId: ThreadId;
}) {
  const gt = useGT();
  const self = useThreadShell(scopeThreadRef(environmentId, threadId));
  const parentId = childParentThreadId(self);
  const parentRef = parentId === null ? null : scopeThreadRef(environmentId, parentId);
  const parent = useThreadShell(parentRef);
  const { openMenu } = useThreadActionMenu({
    threadRef: parentRef,
    projectCwd: null,
    canShareWithGuest: useAtomValue(canShareWithGuestAtom(environmentId)),
  });
  // Only child threads subscribe to the full shell list.
  const shells = useVisibleThreadShells(parent !== null);
  const hiddenKeys = useHiddenThreadKeys();
  const navigate = useNavigate();
  const siblings =
    parentId === null ? [] : siblingThreads(shells, environmentId, parentId, threadId);
  if (parent === null || hiddenKeys.has(threadKey({ environmentId, threadId: parent.id })))
    return null;
  return (
    <>
      <WorkspaceBreadcrumbItem className="shrink">
        <Link
          to="/$environmentId/$threadId"
          params={{ environmentId, threadId: parent.id }}
          aria-label={gt`Open parent thread ${{ title: parent.title }}`}
          onContextMenu={(event) => {
            // The header's own handler opens the current thread's menu.
            event.stopPropagation();
            event.preventDefault();
            openMenu({ x: event.clientX, y: event.clientY }, contextMenuSourceOf(event));
          }}
          className="inline-flex min-w-0 max-w-full items-center rounded-sm text-muted-foreground transition-colors hover:text-foreground focus-visible:outline-hidden focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
        >
          <WorkspaceBreadcrumbText className="max-w-48">{parent.title}</WorkspaceBreadcrumbText>
        </Link>
        {siblings.length > 0 ? (
          <Menu>
            <MenuTrigger
              render={
                <Button
                  size="icon-xs"
                  variant="ghost"
                  aria-label={gt`${plural({ count: siblings.length }, { one: part`Switch to one of ${{ count: siblings.length }} sibling threads`, other: part`Switch to one of ${{ count: siblings.length }} sibling threads` })}`}
                />
              }
            >
              <ChevronsUpDownIcon className="size-3" />
            </MenuTrigger>
            <MenuPopup align="start" aria-label={gt`Sibling threads`}>
              {siblings.map((sibling) => (
                <MenuItem
                  key={sibling.id}
                  onClick={() =>
                    void navigate({
                      to: "/$environmentId/$threadId",
                      params: { environmentId, threadId: sibling.id },
                    })
                  }
                >
                  <MenuItemLabel>{sibling.title}</MenuItemLabel>
                </MenuItem>
              ))}
            </MenuPopup>
          </Menu>
        ) : null}
      </WorkspaceBreadcrumbItem>
      <WorkspaceBreadcrumbSeparator>
        <WorkspaceBreadcrumbText>/</WorkspaceBreadcrumbText>
      </WorkspaceBreadcrumbSeparator>
    </>
  );
}
