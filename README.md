# Tau subagent

A native Go plugin that delegates foreground and background tasks to independent Tau SDK
sessions in goroutines. Each child has its own runtime, logged conversation,
model, prompt, tool selection, working directory, and cancellation context.

## This is a personal project

Tau subagent is something I built for myself, as a plugin for tau. I'm sharing
it because it might be useful to someone else, not because I want to run a
project. Anyone is free to fork
(or rewrite it in Rust, after all, that's what all the cool kids are doing
now-a-days. Who would possibly rewrite something in Go when Rust exists?)
and modify it as they want, and the
[Universal Permissive License](LICENSE) doesn't need my permission for
anything. This has no desire to be a community project, so issues and pull
requests are disabled on GitHub and I'm not looking for contributors. Don't
expect this repo to merge your work or take your direction. Features exist
because I want them, and I fix bugs when they annoy me.

The design follows my needs and tau's, not contributions or feature requests,
and it may change without notice as tau's SDK and plugin interface evolve. If
you need something stable and supported, fork and maintain your own line.

If that works for you, read on.

## Build and load

Use Go 1.26.6 or later. Keep the Tau checkout at `../tau`; the `go.mod`
replacement uses that checkout instead of a published SDK. The implementation
was tested against Tau revision `3011f23515c6bd5a276283eadd6cc0aa6b8b030b`.

Use a Tau host built from that revision or a later revision containing its
session-attribution, RPC extension/reload, and addressed-completion fixes. Older hosts omit `ToolCall.SessionId`, so delegation
fails with `originating session is required`. Rebuilding only this plugin
doesn't update your installed Tau host. The fix binds SDK tool descriptors to
their owning session rather than whichever conversation is active at dispatch.

```sh
go build -o tau-subagent ./cmd/tau-subagent
tau plugin doctor ./tau-subagent
tau --extension /absolute/path/to/tau-subagent
```

You don't need to install either executable. Build Tau in its own module and run
it by path:

```sh
(cd ../tau && go build -o /tmp/tau-subagent-host ./cmd/tau)
/tmp/tau-subagent-host --extension "$PWD/tau-subagent"
```

Keep `tau-package.toml` next to the executable. The manifest sets the foreground
RPC timeout to 900 seconds. The handler limits queueing plus execution to 14
minutes, leaving time for cleanup.

Tau depends on `github.com/losinggeneration/claude-agent-sdk-go`. If module
resolution fails at the public checksum database, use your authorized Git
access and a command-scoped private-module setting:

```sh
GOPRIVATE=github.com/losinggeneration/* go mod tidy
```

## Define an agent

Create `researcher.md` in your Tau configuration directory's `agents` directory
(`$TAU_CONFIG_DIR/agents`, or `~/.tau/agent/agents` by default):

```markdown
---
name: researcher
description: Inspect source files and summarize findings.
model: anthropic/claude-sonnet-4-6
thinking: low
tools: [read, grep, find, ls]
---

Inspect the source relevant to the task. Return findings with file references.
```

Use an explicit model that your Tau installation supports. Claude subscriptions
use Tau's `claude-agent` provider, not an impersonated Claude Code API client.
The plugin uses Tau's credential store and provider resolution.

`model`, a nonempty `tools` list, and a prompt body are required. `name` defaults
to the filename and must match it if specified. `thinking` and `description` are
optional. Unknown fields, tools, wildcard selections, and tool modifiers are
rejected. Supported tools are `read`, `write`, `edit`, `bash`, `grep`, `find`, and
`ls`. Project-owned agent definitions aren't loaded.

Delegation tool schemas advertise configured agent names and descriptions; there
are no built-in names such as `general`. After adding or changing definitions,
run `/reload tau-subagent` to refresh the host's cached tool schemas. Unknown-agent
errors also list available names. Malformed definitions fail registration explicitly.

The parent model can call the `subagent` tool:

```json
{
  "agent": "researcher",
  "task": "Explain how this project loads configuration. Cite file paths.",
  "cwd": "/absolute/path/to/project",
  "notify": true
}
```

### Read-only role profiles

The `examples/agents/` directory contains profiles you can copy into your Tau
configuration directory's `agents/` directory:

| Profile    | Use it for                                                                                 |
| ---------- | ------------------------------------------------------------------------------------------ |
| `planner`  | Investigate a change and return implementation steps, risks, and validation criteria       |
| `reviewer` | Inspect specified code or a supplied diff and return prioritized, actionable findings      |
| `general`  | Self-contained requests, reasoning, and read-only source questions when no specialist fits |

Each profile allows only `read`, `grep`, `find`, and `ls`. They cannot run tests,
execute shell commands, or modify files through those tools. The reviewer needs a
supplied diff for change-specific reviews because it cannot run `git diff`.
Independent sessions and these allowlists are not filesystem sandboxes.

The profiles use Z.ai GLM-5.3-Flash with the documented alternative-model shortlist;
edit their frontmatter or use a per-call override to choose another model. They
continue to receive global and project context instructions through the runtime.
Copying profiles is explicit; installing the plugin doesn't overwrite user agent
definitions. After copying, run `/reload tau-subagent` to refresh advertised names.
No shell-capable `worker` profile is included.

### Coding profile

`examples/agents/coder.md` implements bounded code changes using
`claude-agent/claude-opus-5-5`, with `openai-codex/gpt-6.1-sol` as its preferred
alternative. A per-call `model` override can select either explicitly.

The coder allows `read`, `grep`, `find`, `ls`, `write`, and `edit`, but not `bash`.
It can modify files and add tests; it cannot execute tests, builds, formatters,
or Git commands. Its result must identify validation still required. Global and
project instructions still apply. Use the parent to run permitted validation;
file editing is not a sandbox and can change files outside the working directory.
Copying this profile does not enable a shell-capable worker.

### Override the model for one call

Set optional `model` to a fully qualified `provider/model` identifier:

```json
{
  "agent": "researcher",
  "model": "openai-codex/gpt-6.1-sol",
  "task": "Inspect the cancellation logic.",
  "cwd": "/absolute/path/to/project"
}
```

Omit `model` to use the agent definition's default. This also works for background
calls and for each task in `subagent_parallel`. The override changes only that
child's model/provider: its prompt, tools, thinking configuration, and on-disk
definition stay unchanged. Tau resolves the selected provider's credentials
normally. Empty or unqualified overrides are rejected; unavailable models fail
explicitly rather than falling back silently. After a quota failure, the parent
can submit a new call with a different model. This is a new child with the task
supplied in that call, not a continuation or an automatic retry.

### Suggest models for a retry

An agent can declare a preferred retry shortlist in frontmatter:

```yaml
model: zai/glm-5.3-flash
alternative_models:
  - minimax/MiniMax-M3.1-Flash
  - openai-codex/gpt-6-luna
  - claude-agent/claude-haiku-5-5
```

After a provider error or declined quota wait, the result includes `retry_models`.
Single-call and background-result error text also lists the choices, so the parent
can submit another call with a `model` override. Parallel results and completion
notifications carry the same structured field. No fallback is executed automatically.

Candidates are checked against the child's Tau model registry, deduplicated in
configured order, and omit the attempted model. Quota failures additionally omit
other candidates on the provider reporting exhaustion. A per-call override keeps
the original agent default as another candidate. The list is bounded to eight
qualified identifiers, each at most 256 bytes; unknown catalog entries are omitted
from results. The tool schema describes the configured default and shortlist.

These are **suggestions, not availability checks**: credentials, current quota,
transport health, and compatibility with the agent's thinking/tool configuration
aren't verified. In particular, Claude can remain in a shortlist even while its
subscription quota is exhausted if another provider failed. Tool errors, caller
cancellation, context-loading failures, and other construction failures don't
suggest switching providers. Suggestions aren't persisted or replayed after restart.

## Manage background runs

Delegation runs in the background by default, returning a stable run ID without
waiting for the child. Set `"notify": true` when you intend to act on completion:
Tau delivers the result and starts an idle parent turn or queues steering for a
working parent at the next agent-loop boundary. The parent doesn't need to end
its turn to receive the result. Continue independent work without duplicating the
delegated task, and review completions before starting more work. Don't poll
status/result or run sleep to wait.
Notification remains opt-in; if omitted or false, retrieve the result explicitly.

Set `"foreground": true` only for jobs known to finish quickly. The call waits
for the result, so long jobs risk a parent tool-call timeout. Foreground execution
conflicts with `"notify": true`. Foreground calls also return a run ID in their
structured result. Background runs use a plugin-owned context, not the launch
RPC context.

The former `background` argument is removed and rejected as an unknown field.
Existing callers must remove `"background": true` or replace
`"background": false` with `"foreground": true`. Reload the plugin to refresh
cached tool schemas before using the new interface.

Use the `subagent_run` tool to inspect or cancel a run:

```json
{ "id": "RUN_ID", "action": "status" }
```

Use `"action": "result"` for final output and reported usage, or `"action":
"cancel"` to request cancellation. Result retrieval before completion reports
that the run hasn't finished. Status and cancellation return lifecycle metadata
without copying output. States are `queued`, `running`, `succeeded`, `failed`,
and `cancelled`. Running cancellation settles only after execution and cleanup
finish.

Only the originating parent session can look up or cancel a run. A parent
shutdown or a replacement session's start cancels that parent's unfinished work.
Both lifecycle event orders are covered, including the SDK path where the new
session starts before the old session closes. Switching back to the originating
session permits retrieval of its retained results; a replacement conversation
can't retrieve them. Completion delivery is opt-in, as described below.

The registry retains at most 128 runs and evicts the oldest settled run when
full. If every retained run is active, admission fails. Background work uses a
64-entry queue and two fixed workers, rather than one goroutine per launch.
The same two-execution limit applies to foreground and background calls.
Background runs have no independent timeout: cancel them explicitly or end the
parent session.

Lifecycle metadata is written atomically to
`subagent/host-<TAU_PID>/runs.json` under the original Tau configuration directory,
with private file permissions. Each Tau process has its own plugin, concurrency
limit, registry, and metadata path. Multiple Tau instances can share the same
configuration directory without a global run lock.

This registry holds identity, lifecycle, and the child session ID and log path.
Conversations live in the [session logs](#session-logs). Reloaded plugin processes within the same host coordinate ownership
of that host's metadata file: a staged replacement waits without reading or
writing the live snapshot until the old plugin shuts down. Restored unfinished
runs are marked `cancelled` and `interrupted`; all restored results are unavailable
because output is memory-only. A full host restart normally gets a different PID
and a fresh registry. Old host directories aren't automatically deleted, and PID
reuse can expose old lifecycle records, but not previous output or conversation
history in the registry. The legacy global `subagent/runs.json` is left untouched and isn't used.

## Session logs

Every run writes a native Tau session file beside its parent's:

```text
sessions/--<parent-cwd>--/
  <date>-<id>-<name>.jsonl                 parent
  <parent-id>.subagents/
    --<child-cwd>--/<date>-<id>-<agent>-<run>.jsonl
```

The child's header names the parent in `parent_session`. Run status, launch
responses, completion messages, and `runs.json` carry `session_id` and
`session_log`. Result output ends with a `Session log:` line.

A log holds the system prompt, task, messages, tool calls with arguments, tool
results, usage, and raw provider errors. The plugin adds a `subagent_run` entry
(run ID, agent, model, task, tools) and a `subagent_outcome` entry (state, error,
quota). A log with no outcome belongs to a run that's still active or whose
plugin process died. Setup failures and queued cancellations are logged too. If
the log can't be created, the delegation is rejected.

- Read the JSONL directly, or use `tau sessions export --format json`. Tau's
  `sessions show` and Markdown and HTML exports currently omit tool calls,
  arguments, and error text.
- `/tree`, resume, and `--continue` don't list children. The global
  `tau sessions list` does, and children can be opened by ID.
- Logs are kept as long as you keep them. Deleting or moving a parent session
  with Tau leaves its `.subagents` directory behind.
- A parent with no session file (`--no-session`) gets the same
  `<parent-id>.subagents` directory under the child's project directory.
- The sessions directory comes from `TAU_SESSION_DIR`, then `sessionDir` in user
  settings, then `<config>/sessions`. The plugin can't see `--session-dir` or a
  project's `sessionDir`.

## Execution behavior

- At most two children run at once. Foreground requests wait for a slot;
  background requests queue for a worker. Cancelling queued work doesn't construct a runtime or call a provider.
- Children don't inherit parent history, unsaved settings, virtual models, or
  plugins. User settings and models are read explicitly for each child.
- Children load global context instructions from the original Tau config directory
  and ancestor/project/local context instructions for their own `cwd`, using Tau's
  normal `AGENTS.override.md`/`AGENTS.md`/`CLAUDE.md` precedence. Context read errors
  reject construction before provider work; safety instructions are not silently
  skipped. Context inclusion is not a guarantee of model compliance or a sandbox.
- Child construction disables skill discovery, appended prompt discovery, and
  slash commands. Bootstrap redirects implicit SDK configuration
  discovery to a private temporary directory before starting workers. This
  prevents MCP server startup. It doesn't change the parent process environment.
- Proxy settings are applied once at plugin startup. Per-child proxy changes
  aren't supported. Child configuration never calls `os.Chdir`.
- Read-only configurations must exclude `write`, `edit`, and `bash`. Working
  directories and independent histories aren't filesystem or process sandboxes.
- Progress contains tool names, not tool arguments or output. An eight-entry
  queue and one-second host delivery deadlines keep slow progress from blocking
  child event draining. Skipped updates are counted in the structured result.
- Final output is limited to 64 KiB, with a truncation marker and a structured
  `truncated` flag. Usage appears only when the SDK emits usage events; an absent
  cost isn't reported as zero. These limits bound retained plugin output, not
  the SDK's conversation memory.
- Provider and tool failures, caller cancellation, and session or runtime cleanup
  failures make the delegation fail. Tool failures remain failures even if the
  child produces a recovery response. Any available final output is retained.
  Raw provider error-event diagnostics are withheld because upstream errors can
  contain credentials or response bodies; the parent receives a generic failure.
  Model output itself isn't a secret-redaction boundary.
- Shutdown rejects launches, cancels active and queued work, and joins cooperative
  workers. It reports a timeout rather than a clean shutdown when a dependency
  ignores cancellation. A Go goroutine can't be forcibly terminated.

## Verify changes

```sh
go test ./...
go test -race -count=20 ./...
go vet ./...
golangci-lint run ./...
```

The tests exercise production child construction, the shared runner, and
native plugin RPCs through an in-process gRPC connection. Fixtures use no live
provider credentials or child Tau executable. Tests cover concurrent session
isolation, foreground overlap, cancellation, queueing, failure reporting, bounded
results, slow progress, usage, cleanup errors, and shutdown timeout reporting.
Background tests cover launch-RPC independence, shared concurrency, explicit
retrieval, parent lifecycle ordering, admission/switch races, metadata recovery,
retention, and concurrent lookup/cancellation/shutdown. An integration test uses
Tau's actual SDK session construction, native plugin manager, and in-process
plugin transport to verify SDK tool dispatch, parent attribution, and
switch-triggered cancellation.
The standalone SDK probe has been removed.

Opt-in smoke tests use the production runner and the built native executable:

```sh
TAU_SUBAGENT_LIVE_MODEL=openai-codex/gpt-6.1-sol \
  go test ./internal/subagent -run '^TestLiveProviderSmoke$' -v -count=1
TAU_SUBAGENT_BINARY="$PWD/tau-subagent" \
  TAU_SUBAGENT_LIVE_MODEL=openai-codex/gpt-6.1-sol \
  go test ./internal/subagent -run '^TestBuiltPluginHostSmoke$' -v -count=1
```

The live SSE check passed for `openai-codex/gpt-6.1-sol`,
`minimax/MiniMax-M2.7`, and `zai/glm-4.7`: response, six usage fields, and
cancellation after upstream response bytes were observed. It forces SSE so the
HTTP observer can prove the request is in flight. WebSocket cancellation isn't
covered. `claude-agent/haiku` returned its quota reset timestamp promptly in the quota-specific live check; successful output and cancellation during generation remain unverified for that exhausted account.

A deterministic test exercises Bootstrap's production OAuth refresh path with
expired fixture credentials, two concurrent children, one refresh, persistence
of rotated tokens, and refreshed-token delivery to both children. It redirects
the token endpoint to loopback; it doesn't rotate your real account's tokens.

The built-plugin check passed live scoped SDK delegation before and
after staged reload through Tau's actual plugin manager, with parent identity
preserved. Unscoped calls still fail closed. Without the live-model variable,
that test checks agent-loading dispatch without making a provider request.
The doctor check passed handshake and all three tool registrations. See
[verification status](VERIFICATION.md) for acceptance evidence and remaining
host-mode checks.

Run all host checks without live credentials or installation:

```sh
python3 scripts/verify-hosts.py \
  --tau /tmp/tau-subagent-host --plugin "$PWD/tau-subagent"
```

The script uses Python's standard library, a loopback SSE provider, temporary
configuration, the actual Tau and plugin executables, and a PTY for TUI checks.
It checks CLI text/JSON output, JSON/RPC progress, RPC completed background
result retrieval, foreground interrupt, and background cancel/switch/named
reload/shutdown. Cancellation checks wait until the provider receives the
request and verify the HTTP connection closes. The TUI test holds the child
until progress appears in terminal output, then verifies its final response.
Text mode prints tool calls and results but doesn't print progress events.
No display server is required.

## Running subagent status

The TUI status area displays a compact host-wide summary while children are active:

```text
Subagents: 2 running · 1 queued
```

The count includes foreground and background children in this Tau instance, not
other Tau processes. It contains no tasks, output, model names, or session details.
A cancelling child remains running until cleanup settles. Parent switching cancels
old work; counts clear once that work settles. The indicator disappears when idle.
Existing tool progress and completion messages are unchanged.

The plugin samples counts every 100 milliseconds and sends only changed values
through Tau's existing status API. Short-lived states can be coalesced. Delivery
runs outside registry locks with a one-second deadline, retries failed updates,
and attempts to clear the indicator when the reporter stops. A disconnected or
uncooperative host can prevent a clear; status transport errors are logged rather
than failing otherwise successful child work. Older plugin generations must be
reloaded to start the reporter. No widget, dashboard, or interactive controls are
added.

## Completion notifications

Set `"notify": true` on a default-background delegation to request one completion
message. This conflicts with `"foreground": true`. The plugin addresses the
originating parent explicitly and asks Tau to start an idle turn or steer a working parent at the next agent-loop boundary,
before its next model response. Steering doesn't interrupt an in-flight model
response or tool batch, and the parent doesn't need to end its turn first.
Review completions before starting additional work and adjust the plan as needed.
RPC and TUI completion rendering are verified. One-shot CLI hosts exit when their
prompt finishes; notifications do not keep those processes alive.

Delivery is attempted once with a five-second deadline, without retries.
`delivery` is `sending`, `delivered`, or `failed` in run status. `delivered` means
host admission, not successful model processing. A lost acknowledgement can
mean a message was admitted even though status reports failure. Explicit result
retrieval stays available. Cancelled work does not notify. Restarted metadata
never replays notifications. Older hosts without the addressed RPC reject it;
the plugin never falls back to sending into the active conversation.

## Parallel tasks

`subagent_parallel` accepts 1–16 independent tasks and returns an array in input
order, each containing `run` and an optional admission `error`:

```json
{
  "tasks": [
    {
      "agent": "researcher",
      "task": "Inspect configuration.",
      "cwd": "/project"
    },
    { "agent": "researcher", "task": "Inspect tests.", "cwd": "/project" }
  ],
  "notify": true
}
```

The batch uses the same two-execution limit and ownership rules. It defaults to
background execution with independent management IDs. Set `"notify": true` for
one completion per child, or `"foreground": true` only for known-quick batches
that should wait for results (the two options conflict). Definitions and request
fields are validated before admission. Admission is not transactional: a queue,
storage, or lifecycle failure can reject individual tasks after others start.
Each result records that failure. Foreground cancellation applies to the whole
batch; background cancellation uses each run ID. Each child retains its usual
64 KiB output limit, so aggregate output can reach about 1 MiB plus metadata.

Workflow scripts, worktrees, budgets, richer dashboards, and resumable children
are outside this implementation plan's required scope.

### Provider quota waits

By default, a child returns a failed run as soon as Tau reports a provider quota
wait. Its result includes `quota.provider` and, when available,
`quota.resets_at` as a UTC RFC 3339 timestamp. The plain-text error also includes
the reset time. Retrieve a background run's result to read these fields. Reset
times are provider estimates, not admission guarantees.

To keep a child waiting until the provider's quota resets, add this optional
agent frontmatter field:

```yaml
wait_for_quota: true
```

Waiting occupies a concurrency slot. Cancellation, parent lifecycle changes,
and the foreground deadline still apply. This policy only handles structured
quota waits; ordinary transient-error retries are unchanged. Providers that
fail without a structured quota event cannot supply these fields.

A failed run ID identifies a result, **not a resumable session**. Its
[session log](#session-logs) records what happened. After the reset, submit a new
task with any required context. This plugin doesn't continue a child
conversation or issue continuation tokens.
