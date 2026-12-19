import type { RunId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestratorMcpFailure,
  OrchestratorMcpThreadSendResult,
} from "@t3tools/contracts/orchestratorMcp";
import type { PeerReturnPair } from "@t3tools/contracts/peerTask";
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
