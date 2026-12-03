// @effect-diagnostics nodeBuiltinImport:off - Runs the real Knip CLI against a disposable on-disk project.
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeProcess from "node:process";
import * as NodeStreamConsumers from "node:stream/consumers";
import { expect, it } from "vite-plus/test";

it("agrees with an uncached run after a new file takes over an import or an imported type changes", async () => {
  // Keeping the disposable project here gives it the same Effect installation as the scripts.
  const root = NodeFS.mkdtempSync(NodePath.join(import.meta.dirname, ".knip-test-"));
  const cwd = NodePath.join(root, "cached");
  const write = (file: string, content: string) => {
    NodeFS.mkdirSync(NodePath.dirname(NodePath.join(cwd, file)), { recursive: true });
    NodeFS.writeFileSync(NodePath.join(cwd, file), content);
  };
  const run = async (project = cwd) => {
    const child = NodeChildProcess.spawn(
      NodeProcess.execPath,
      [NodePath.join(import.meta.dirname, "knip-check.ts"), "--cwd", project],
      { stdio: ["ignore", "pipe", "pipe"] },
    );
    const [stdout, stderr, status] = await Promise.all([
      NodeStreamConsumers.text(child.stdout),
      NodeStreamConsumers.text(child.stderr),
      new Promise<number | null>((resolve) => child.once("close", resolve)),
    ]);
    return { status, output: stdout + stderr };
  };
  // Side by side: one after another, these runs neared the test timeout on CI.
  const runBoth = () => {
    const fresh = NodeFS.mkdtempSync(NodePath.join(root, "uncached-"));
    NodeFS.cpSync(cwd, fresh, {
      recursive: true,
      filter: (file) => NodePath.basename(file) !== "node_modules",
    });
    return Promise.all([run(), run(fresh)]);
  };
  try {
    write("package.json", JSON.stringify({ private: true, workspaces: ["apps/*"] }));
    write(
      "knip.json",
      JSON.stringify({
        // As in knip.jsonc.
        rules: { types: "off", nsTypes: "off" },
        workspaces: { "apps/web": { entry: ["main.ts"], project: ["**/*.ts"] } },
      }),
    );
    write(
      "apps/web/package.json",
      JSON.stringify({ name: "web", type: "module", dependencies: { effect: "*" } }),
    );
    write(
      "apps/web/tsconfig.json",
      JSON.stringify({
        compilerOptions: {
          module: "ESNext",
          moduleResolution: "Bundler",
          lib: ["ESNext"],
          types: [],
        },
      }),
    );
    write(
      "apps/web/main.ts",
      `
      import "./entry";
      const kept: import("./shape/index").Shape | undefined = undefined;
      console.log(kept);
    `,
    );
    write("apps/web/entry.ts", `export const Value = null as unknown as import("./shape").Shape;`);
    write(
      "apps/web/shape/index.ts",
      `import * as S from "effect/Schema"; export type Shape = typeof S.String;`,
    );
    const first = await run();
    expect(first.status, first.output).toBe(0);
    // A second run answers from both caches.
    expect(await run()).toEqual(first);

    // "./shape" now resolves here; entry.ts and shape/index.ts are untouched.
    write("apps/web/shape.ts", `export type Shape = { id: number };`);
    const [takenOver, takenOverUncached] = await runBoth();
    expect(takenOver.status, takenOver.output).toBe(1);
    expect(takenOver.output).toContain("Value");
    expect(takenOver.output).not.toContain("shape.ts");
    expect(takenOver).toEqual(takenOverUncached);

    // Only a file that entry.ts imports changes.
    write(
      "apps/web/shape.ts",
      `import * as S from "effect/Schema"; export type Shape = typeof S.Number;`,
    );
    const [schemaAgain, schemaAgainUncached] = await runBoth();
    expect(schemaAgain.status, schemaAgain.output).toBe(0);
    expect(schemaAgain).toEqual(schemaAgainUncached);
  } finally {
    NodeFS.rmSync(root, { recursive: true, force: true });
  }
});
