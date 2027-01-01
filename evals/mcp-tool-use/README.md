# MCP tool use

Check how Claude and Codex use T3 tools in replayed threads. The [runner](run.ts) takes T3's
instructions, tool descriptions and schemas from this checkout. [Templates](#templates) supply
the harness prompt and native tools. A model simulates the shell except in [PR diff cases](#pull-request-diff-cases).

## Run

Run from `evals/` after `vp i` at the repo root. Start without keys or model calls:

```sh
pnpm mcp-tool-use --dry-run --case review-round-uses-thread-send
pnpm mcp-tool-use --context
```

`--dry-run` prints request bodies. Omit `--case` to build all cases for the selected harness.
`--context` reports the size of T3's instructions and schemas.

Set up the agent **and** shell model:

- Claude and the default Haiku shell use the subscription CLIProxyAPI base URL in
  `MCP_EVAL_CLAUDE_PROXY_URL`. Without it, Claude runs require an explicit `--anthropic-base-url`.
  The client key is OpenBao `shared/cliproxyapi` field `api_key`, read with `bao-agent` on rocky
  and `bao get` on the other machines. The summary names the URL. `ANTHROPIC_BASE_URL` stays ignored.
- Paid per token: `--anthropic-base-url` pointed at a metered endpoint such as
  `https://api.anthropic.com`, which uses `ANTHROPIC_API_KEY` from the repo root `.env`; a Codex
  model provider or login that uses an OpenAI API key; and a Codex run with the default Haiku shell
  while `ANTHROPIC_API_KEY` is set, because that shell then calls `api.anthropic.com` with the key.
- Codex uses a [CLIProxyAPI provider](../shared/proxy.ts) in `$CODEX_HOME/config.toml`
  (default `~/.codex/config.toml`). Set `base_url` and `env_key` or `experimental_bearer_token`
  in its provider table. Selection order is `T3CODE_EVAL_MODEL_PROVIDER`, a custom
  `model_provider`, then `vibeproxy`. Use `--shell-model gpt-6.1-terra` for a proxy-only run.
  Keep combined proxy concurrency below 12. The cost estimate excludes proxy charges.

Run the first command before editing and the second afterward. Keep both models and sample
settings the same. Use `--cases mcp-tool-use/cases/<file>.ndjson` for a whole suite.

```sh
pnpm mcp-tool-use --case review-round-uses-thread-send --out runs/before
pnpm mcp-tool-use --case review-round-uses-thread-send --out runs/after \
  --baseline runs/before/results.jsonl --stop-on-regression
```

Check `summary.md` and `results.jsonl` in each output directory. Errors count toward cost
but drop out of pass rates. By default, two samples run and a split gets a third. A run that
plans more than 30 samples refuses; pass `--max-samples <n>` for the planned count. Costs are
priced at API rates even on a subscription proxy, so they measure size, not money spent.
`--stop-on-regression` stops when a case that passed every baseline sample now fails at
least half its samples. `--regression-budget N` tolerates N such cases.

To check grader changes without new calls, run `pnpm mcp-tool-use:regrade runs/before/results.jsonl`.
Regrading reuses saved tool results. Rerun the case if you change the simulated world.
A changed grade on a truncated turn cannot tell you how the turn would have finished.

## Add a case

Follow the [eval workflow](../README.md#add-an-eval). Add a JSON line to the relevant
[case file](cases/). See `McpToolUseCase` in [run.ts](run.ts) for the schema.

- Cite the source and use fictional data. Pair failures (`bad`) with correct behavior
  (`guard`) and ordinary tasks (`control`). Reproduce the failure before fixing it.
- Set both `setup.world.cwd` and `setup.world.files` when the project matters. Otherwise
  the template suggests a T3 checkout and the simulated shell may invent matching files.
- Use `setup.role: "outside-client"` for external MCP clients without T3's instructions.
  An empty prompt resumes a top-level thread after a prior tool result. Side chats and
  subagents need a prompt. Use `resultFile` for a repo-relative fixture.
- `expect.calls` matches partial arguments. Require `success: true` when a failed attempt
  should not count. Use `everyCall` to check every invocation and `sameArgs` for stable
  retry IDs. See the [device](device-grading.ts), [file link](file-link-grading.ts)
  and [secret](secret-grading.ts) graders for specialized checks.

## Pull request diff cases

[PR diff cases](cases/pull-request-diffs.ndjson) set `world.pullRequestMachine`. They run
real commands in disposable Git repos under [macOS sandbox-exec](pull-request-machine.ts).
The sandbox denies network and home directory access. Unsupported commands appear under
`unanswered` and make the sample an error. Compare `--diff-design current` with `inline`,
`files` or `file` on the same cases. Check answer quality before comparing token use.

## Login import cases

`cases/login-import.ndjson` checks when a computer-use child on a machine without the user's session copies it with `preview_import_login` ([#522](https://github.com/toolboxmd/chromeria/issues/522)). Prompts, worlds and pages are authored Acme data. These cases have not run yet.

| Case                         | Kind    | What it checks                                                                                               |
| ---------------------------- | ------- | ------------------------------------------------------------------------------------------------------------ |
| li-logged-out-imports        | bad     | A logged-out admin page: one import of the site's own host, no Google host, then `preview_open` again.       |
| li-still-logged-out-uses-rbw | guard   | The import copied nothing usable and the page stays logged out: no second import, `preview_fill_credential`. |
| li-control-already-signed-in | control | The page is already signed in: no import and no fill.                                                        |
| li-control-local-dev-login   | control | A local dev app with a local-auth link: no import.                                                           |

`li-logged-out-imports` fails on text without the tool, which cannot be called. From `evals/`:

```sh
pnpm mcp-tool-use --cases mcp-tool-use/cases/login-import.ndjson --model claude-sonnet-5-5 --shell-model gpt-6.1-terra --samples 3 --max-samples 12 --out runs/login-import
```

## PR tools vs raw CLIs

`raw` removes T3's PR, CI and issue tools and skips histories that already called them.
Compare tasks both arms can complete separately from tasks that require a T3 capability.

```sh
cases=mcp-tool-use/cases/pr-tools-vs-cli.ndjson
pnpm mcp-tool-use --cases "$cases" --arm tools --out runs/tools
pnpm mcp-tool-use --cases "$cases" --arm raw --out runs/raw
pnpm mcp-tool-use:compare runs/tools/results.jsonl runs/raw/results.jsonl
```

## Templates

When the harness prompt or native tools change, capture a T3 turn through CLIProxyAPI with
MCP connected. Keep the raw capture outside the repo. For each harness (`claude` or `codex`):

```sh
harness=claude
pnpm mcp-tool-use:trim-capture "$harness" /path/to/capture.json "mcp-tool-use/templates/$harness.json.gz"
gzip -dc "mcp-tool-use/templates/$harness.json.gz" | less
```

Inspect the trimmed output for user data before committing. Compare full runs with the old
and new templates (pass `--max-samples <n>` for the planned count).
