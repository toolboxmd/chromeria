import type {
  OrchestratorMcpFailure,
  OrchestratorMcpThreadSendResult,
  PeerReturnPair,
  RunId,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import type * as Effect from "effect/Effect";

/** The authority owner verifies the pair before entering ordinary thread intake. */
export class PeerNoticeDelivery extends Context.Service<
  PeerNoticeDelivery,
  {
    readonly deliver: (
      pair: PeerReturnPair,
      runId: RunId,
      text: string,
      mode: "auto" | "queue",
      identity: string,
    ) => Effect.Effect<OrchestratorMcpThreadSendResult, OrchestratorMcpFailure>;
  }
>()("t3/peer/PeerNoticeDeliveryService/PeerNoticeDelivery") {}
