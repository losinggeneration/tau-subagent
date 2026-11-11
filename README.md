# Tau subagent

A native Go plugin that delegates foreground and background tasks to independent Tau SDK
sessions in goroutines. Each child has its own runtime, ephemeral conversation,
model, prompt, tool selection, working directory, and cancellation context.

## Build and load

Use Go 1.26.6 or later. Keep the Tau checkout at `../tau`; the `go.mod`
replacement uses that checkout instead of a published SDK. The implementation
was tested against Tau revision `85505811b644a8c68488ae975304f1ee02536897`.

Use a Tau host built from that revision or a later revision containing its
session-attribution and RPC extension/reload fixes. Older hosts omit `ToolCall.SessionId`, so delegation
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

The parent model can call the `subagent` tool:

```json
{
  "agent": "researcher",
  "task": "Explain how this project loads configuration. Cite file paths.",
  "cwd": "/absolute/path/to/project"
}
```

## Manage background runs

Add `"background": true` to a `subagent` call to return a stable run ID without
waiting for the child. The run uses a plugin-owned context, not the launch RPC
context. Foreground calls also return a run ID in their structured result.

Use the `subagent_run` tool to inspect or cancel a run:

```json
{"id": "RUN_ID", "action": "status"}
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
can't retrieve them. No completion messages or automatic turns are sent.

The registry retains at most 128 runs and evicts the oldest settled run when
full. If every retained run is active, admission fails. Background work uses a
64-entry queue and two fixed workers, rather than one goroutine per launch.
The same two-execution limit applies to foreground and background calls.
Background runs have no independent timeout: cancel them explicitly or end the
parent session.

Lifecycle metadata is written atomically to `subagent/runs.json` under the
original Tau configuration directory, with private file permissions. Tasks,
agent prompts, outputs, usage, credentials, and provider error details aren't
persisted. After restart, unfinished metadata is marked `cancelled` and
`interrupted`; no goroutine resumes. All restored records report
`result_unavailable` because results are kept only in memory. A file lock allows
only one plugin process to own that metadata path. A staged replacement can
initialize while the previous instance owns it, without reading or writing the
live snapshot. Its first delegation or management call acquires ownership and
restores metadata after the previous instance shuts down. Calls while another
instance owns the file fail explicitly and can be retried; they don't make the
registry permanently unavailable. Use separate Tau configuration directories
for simultaneously active plugin instances.

## Execution behavior

- At most two children run at once. Foreground requests wait for a slot;
  background requests queue for a worker. Cancelling queued work doesn't construct a runtime or call a provider.
- Children don't inherit parent history, unsaved settings, virtual models, or
  plugins. User settings and models are read explicitly for each child.
- Child construction disables context-file and skill discovery, appended prompt
  discovery, and slash commands. Bootstrap redirects implicit SDK configuration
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
covered. `claude-agent/haiku` timed out and remains unverified.

A deterministic test exercises Bootstrap's production OAuth refresh path with
expired fixture credentials, two concurrent children, one refresh, persistence
of rotated tokens, and refreshed-token delivery to both children. It redirects
the token endpoint to loopback; it doesn't rotate your real account's tokens.

The built-plugin check passed live scoped SDK delegation before and
after staged reload through Tau's actual plugin manager, with parent identity
preserved. Unscoped calls still fail closed. Without the live-model variable,
that test checks agent-loading dispatch without making a provider request.
The doctor check passed handshake and both tool registrations. See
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

Automatic completion delivery and workflow conveniences aren't implemented.
Automatic messaging remains gated on session-addressed delivery and tests for
turn admission, rendering, and duplicate delivery in the selected host modes.
Explicit result retrieval remains the supported completion path.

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

Child sessions are ephemeral. A failed run ID identifies a result, **not a
resumable session**. After the reset, submit a new task with any required context.
Continuing the same child would require a separate persistent-history feature;
this plugin does not retain child conversations or issue continuation tokens.
