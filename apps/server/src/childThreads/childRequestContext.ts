import type { OrchestrationMessageContext } from "@t3tools/contracts/composerContext";

/** Only the server can set a wake's attribution. Edits must preserve it. */
export function keepChildRequestAttribution<
  C extends { readonly context?: OrchestrationMessageContext | undefined },
>(next: C, original: OrchestrationMessageContext | undefined): C {
  if (next.context === undefined) return next;
  const {
    childRequest: _claimed,
    outboundMessage: _mail,
    consultation: _consultation,
    agreement: _agreement,
    ...context
  } = next.context;
  const childRequest = original?.childRequest;
  return {
    ...next,
    context: {
      ...context,
      ...(childRequest === undefined ? {} : { childRequest }),
      ...(original?.consultation === undefined ? {} : { consultation: original.consultation }),
      ...(original?.outboundMessage === undefined
        ? {}
        : { outboundMessage: original.outboundMessage }),
    },
  };
}
