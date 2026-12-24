import type { PreviewSiteHold } from "@t3tools/contracts/preview";
import { T, Var } from "gt-react";
import { ShieldAlertIcon } from "lucide-react";

import { Alert, AlertAction, AlertDescription, AlertTitle } from "~/components/ui/alert";
import { Button } from "~/components/ui/button";

/** Agents stopped on this site; the person passes its check in this tab, then says so. */
export function SiteHoldBanner({
  hold,
  onDone,
  onOpen,
  className = "m-2",
}: {
  readonly hold: PreviewSiteHold;
  readonly onDone: () => void;
  /** Set where the tab is not already in view, such as the chat. */
  readonly onOpen?: () => void;
  readonly className?: string;
}) {
  const site = hold.site;
  return (
    <Alert variant="warning" className={className}>
      <ShieldAlertIcon />
      <AlertTitle>
        {hold.kind === "challenge" ? (
          <T>
            <Var>{site}</Var> asks for a human check
          </T>
        ) : (
          <T>
            <Var>{site}</Var> blocked this browser
          </T>
        )}
      </AlertTitle>
      <AlertDescription>
        {hold.kind === "challenge" ? (
          <T>
            Agents stopped acting on this site. Take control, pass the check, release control, then
            tell the agent to continue.
          </T>
        ) : (
          <T>
            Agents stopped acting on this site. Clear the hold when the site works again in this
            browser.
          </T>
        )}
      </AlertDescription>
      <AlertAction>
        {onOpen ? (
          <Button variant="outline" size="sm" onClick={onOpen}>
            <T>Open tab</T>
          </Button>
        ) : null}
        <Button variant="default" size="sm" onClick={onDone}>
          {hold.kind === "challenge" ? <T>Done</T> : <T>Clear hold</T>}
        </Button>
      </AlertAction>
    </Alert>
  );
}
