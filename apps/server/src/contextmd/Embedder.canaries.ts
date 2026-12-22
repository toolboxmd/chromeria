// oxlint-disable-next-line effecttsgo/node-builtin-import -- Synchronous startup identity and fixture checks.
import * as NodeCrypto from "node:crypto";
import { reference } from "./Embedder.canaries.generated.ts";

export const passage_format = "p2-v1";
export interface EmbedderConfig {
  readonly model: string;
  readonly url: string;
  readonly dims: number;
  readonly pooling: string;
  readonly query_prefix: string;
  readonly doc_prefix: string;
  readonly max_tokens: number;
  readonly timeout_ms: number;
  readonly canary: string;
}

export const sha256 = (bytes: string | Uint8Array) =>
  NodeCrypto.createHash("sha256").update(bytes).digest("hex");

const bge = {
  model: "bge-m3",
  model_repo: "mlx-community/bge-m3-mlx-8bit",
  model_revision: "7eca4a1c6ea1a0c5efc37598b369012f3985910f",
  weights_sha256: "57b597e5aa8c102c2698cc0915760a839e4c1a30bff0a46d7883d27d3f010720",
  canary_reference_sha256: "f9b5204bf3bad2db4135ca1a6d93b6051fe78319d7ddee25370b7169a02c82bc",
  dims: 1024,
  pooling: "cls",
  query_prefix: "",
  doc_prefix: "",
  max_tokens: 8192,
};

// PolDense-1B (1792 dimensions) needs its own revision, weights and oracle before enabling it.
const registry = new Map([["bge-m3-cls-v1", { ...bge, reference }]]);
interface Canary {
  text: string;
  vector: number[];
  sha256_f32le: string;
}

export function contractSha(pin: typeof bge) {
  return sha256(
    JSON.stringify([
      pin.model,
      pin.model_repo,
      pin.model_revision,
      pin.weights_sha256,
      pin.canary_reference_sha256,
      pin.dims,
      pin.pooling,
      pin.query_prefix,
      pin.doc_prefix,
      pin.max_tokens,
      passage_format,
    ]),
  );
}

export function contract(id: string, config: EmbedderConfig) {
  const pin = registry.get(id);
  if (
    !pin ||
    config.canary !== id ||
    contractSha({ ...pin, ...config }) !== contractSha(pin) ||
    !pin.model_revision ||
    !pin.weights_sha256 ||
    !pin.model_repo ||
    sha256(pin.reference) !== pin.canary_reference_sha256
  )
    return null;
  const fixture = JSON.parse(pin.reference) as {
    canaries: Canary[];
    revision: string;
    dimensions: number;
  };
  if (
    fixture.revision !== pin.model_revision ||
    fixture.dimensions !== pin.dims ||
    fixture.canaries.length !== 3
  )
    return null;
  for (const { vector, sha256_f32le } of fixture.canaries) {
    if (vector.length !== pin.dims || !vector.every(Number.isFinite)) return null;
    const bytes = Buffer.alloc(4 * pin.dims);
    vector.forEach((value, i) => bytes.writeFloatLE(value, 4 * i));
    if (sha256(bytes) !== sha256_f32le) return null;
  }
  return { contract_sha: contractSha(pin), canaries: fixture.canaries };
}
