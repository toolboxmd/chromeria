// oxlint-disable effecttsgo/node-builtin-import -- Promise adapter for the value-free list of undelivered removals.
import { CookieMirrorKey } from "@t3tools/contracts/browserCookieMirror";
import * as Schema from "effect/Schema";
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";

const Removals = Schema.Struct({
  version: Schema.Literal(1),
  profiles: Schema.Array(Schema.Struct({ id: Schema.String, keys: Schema.Array(CookieMirrorKey) })),
});
const decode = Schema.decodeUnknownSync(Schema.fromJsonString(Removals));
const encode = Schema.encodeSync(Schema.fromJsonString(Removals));

export type ProfileRemovals = (typeof Removals.Type)["profiles"];

/**
 * Removals the desktop saw accepted while their profile was closed. It never resends those, so a
 * sign-out has to survive a server restart. Holds cookie identities, never values.
 */
export class ServerCookieMirrorRemovals {
  private readonly path: string;
  constructor(path: string) {
    this.path = path;
  }
  async read(): Promise<ProfileRemovals> {
    try {
      return decode(await NodeFSP.readFile(this.path, "utf8")).profiles;
    } catch (error) {
      if (error !== null && typeof error === "object" && "code" in error && error.code === "ENOENT")
        return [];
      // oxlint-disable-next-line preserve-caught-error -- Schema errors include the raw document.
      throw new Error("Could not read undelivered cookie removals.");
    }
  }
  async write(profiles: ProfileRemovals) {
    const temporary = `${this.path}.tmp`;
    await NodeFSP.mkdir(NodePath.dirname(this.path), { recursive: true });
    await NodeFSP.writeFile(temporary, encode({ version: 1, profiles }), { mode: 0o600 });
    await NodeFSP.rename(temporary, this.path);
  }
}
