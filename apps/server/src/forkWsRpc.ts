import { FeatureMapRpcs } from "@t3tools/contracts/featureMap";
import { IssueLinksRpcGroup } from "@t3tools/contracts/issueLinks";
import { IssueRpcs } from "@t3tools/contracts/issues";
import { PromachosHomeRpcGroup } from "@t3tools/contracts/promachosHome";
import { PromachosVoiceRpcGroup } from "@t3tools/contracts/promachosVoice";
import {
  DeviceViewerClientRpcGroup,
  PreviewViewerClientRpcGroup,
  RpcScopeAuthorization,
} from "@t3tools/contracts/rpc";
import { ScheduledTaskRunsRpcGroup } from "@t3tools/contracts/scheduledTaskRuns";
import { SpectrumRpcGroup } from "@t3tools/contracts/spectrumRpc";
import * as RpcGroup from "effect/rpc/RpcGroup";
import { RpcInstrumentation } from "./observability/RpcInstrumentation.ts";

export const group = RpcGroup.make(...IssueRpcs, ...FeatureMapRpcs)
  .merge(
    PromachosHomeRpcGroup,
    PromachosVoiceRpcGroup,
    IssueLinksRpcGroup,
    ScheduledTaskRunsRpcGroup,
    SpectrumRpcGroup,
    DeviceViewerClientRpcGroup,
    PreviewViewerClientRpcGroup,
  )
  .middleware(RpcScopeAuthorization)
  .middleware(RpcInstrumentation);

export const methods = Array.from(group.requests.values(), (rpc) => rpc._tag);
