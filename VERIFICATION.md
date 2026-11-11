# Verification status

Steps 1–3 of the implementation plan have deterministic coverage in production
code. Tau revision `0f0156ccf040fbd92e27e7f04f9cf0a2c5d716e4` fixes the host
session-attribution blocker. Live delegation through the built native plugin
and SDK manager passed. CLI text/JSON, RPC lifecycle, and PTY TUI progress/output checks also pass.

## Host session attribution

Tau's `ExecutePluginToolResultForSession` forwards the owning session ID into
`ToolCall.SessionId`. SDK tool descriptors retain that owner at startup and
registry refresh. Regression tests delay an old call during argument
preparation while a replacement session is constructed, then verify the old
call keeps its original identity. The legacy unscoped manager API leaves the
identity empty rather than consulting the active UI session.

`TestSDKParentSwitchCancelsBackground` exercises delegation through the actual
SDK tool descriptor and native manager over in-process gRPC. It checks the run's
parent ID, switch-triggered cancellation, and rejection of replacement-session
retrieval. `TestBuiltPluginHostSmoke` exercises the executable through the same
SDK/manager path. With a live model selected, it verifies successful delegation
and parent identity before and after staged reload. Unscoped calls still return
`originating session is required`.

Older hosts, including `c5bc528cd1ac2b74b1da431b622f033eceea3ae6`, omit the
session ID and cannot delegate. Build the host from the fixed revision as well
as rebuilding the plugin. No installation is needed. Host checks build Tau from its own module and execute
the resulting file directly. Revision `85505811b644a8c68488ae975304f1ee02536897`
also fixes explicit extension discovery in the RPC subcommand and coordinated
`/reload` forwarding through its command-session adapter. Those two omissions
were found by running the actual RPC host.

## Deterministic acceptance evidence

| Acceptance check | Evidence |
| --- | --- |
| Independent concurrent prompts, histories, directories, tools, model and thinking options | `TestConcurrentSessionIsolation` |
| Child cancellation and provider failure don't cancel siblings or parent | `TestCancellationIsIndependent`, `TestProviderFailureIsIndependent` |
| Shared foreground/background concurrency; queued cancellation doesn't call the provider | `TestSharedConcurrencyAndQueuedCancellation`, `TestRunnerCancellationQueueAndShutdown`, `TestConcurrentForegroundRuns` |
| Provider and tool failures are explicit | `TestRunnerFailures`, `TestFailuresAreObservable` |
| Session/runtime cleanup failures fail the run and shutdown, including failed session construction | `TestCleanupFailureThroughPluginLifecycle`, `TestCleanupPreservesFailures` |
| Errors remain visible in tool output when Tau's SDK drops `ErrorMessage` | `TestToolFailuresHaveVisibleOutput`; failure-output assertions in lifecycle tests |
| Raw provider error events aren't echoed into results | `TestProviderErrorsAreNotEchoed` |
| Bounded output/progress, event draining, slow-progress cancellation | `TestRunnerForeground`, `TestCollectBoundsAndMissingEnd`, `TestRunnerSlowProgressCancellation` |
| Background launch returns independently of execution and launch-RPC cancellation | `TestBackgroundOutlivesLaunchRPC`, `TestBackgroundToolLifecycle` |
| Parent switch/end cancellation, ownership and switch/admission races | `TestParentLifecycleOrders`, `TestLaunchRacingParentSwitch`, `TestSDKParentSwitchCancelsBackground` |
| Cooperative shutdown joins; uncooperative shutdown reports timeout | `TestConcurrentShutdownAndLookup`, `TestRunnerShutdownTimeout` |
| Explicit tool allowlist; read-only selection; no recursive plugin, MCP, or context discovery | `TestAgentDefinitions`, `TestFailuresAreObservable`, `TestBootstrapExcludesImplicitResources` |
| Restart metadata marks interruption and unavailable output; bounded retention and queue | `TestRestartMetadata`, `TestRetentionAndLookupRaces`, `TestBackgroundQueueIsBounded` |
| Exclusive metadata ownership with safe staged replacement | `TestMetadataHasOneOwner`, `TestStagedReplacementDefersMetadataOwnership` |
| Concurrent construction, execution, cancellation, lookup and shutdown | Race-enabled suite, repeated 20 times |
| Automatic completion turn admission, rendering and duplicate delivery | Not applicable: automatic delivery is disabled |

A staged instance starts in standby when the metadata file is locked. It doesn't
read or write the live snapshot, including on lifecycle events or shutdown.
Delegation and management calls retry exclusive ownership; after handoff they
restore the previous owner's final metadata. Separate simultaneously active
instances still need separate Tau configuration directories.

## Executed checks

The following checks passed with Go 1.27.3 on Linux:

```sh
go test ./...
go test -race -count=20 ./...
go vet ./...
golangci-lint run ./...
go build -o tau-subagent ./cmd/tau-subagent
tau plugin doctor ./tau-subagent
git diff --check
```

Default tests don't need live credentials or a built executable. The doctor
check verifies API 1, the `subagent` and `subagent_run` tools, and the
`session_start` and `session_shutdown` subscriptions.

These opt-in checks also passed:

```sh
TAU_SUBAGENT_LIVE_MODEL=openai-codex/gpt-6.1-sol \
  go test ./internal/subagent -run '^TestLiveProviderSmoke$' -v -count=1
TAU_SUBAGENT_BINARY="$PWD/tau-subagent" \
  TAU_SUBAGENT_LIVE_MODEL=openai-codex/gpt-6.1-sol \
  go test ./internal/subagent -run '^TestBuiltPluginHostSmoke$' -v -count=1
```

Live SSE checks passed for `openai-codex/gpt-6.1-sol`,
`minimax/MiniMax-M2.7`, and `zai/glm-4.7`. Each loaded configured credentials,
returned the smoke response, reported six usage fields, and settled cancellation
only after response-body bytes were observed at the HTTP transport boundary.
The test forces SSE; the initial auto-transport Codex attempt used a WebSocket,
which the HTTP observer couldn't see, and timed out. This isn't a WebSocket
cancellation assertion. `claude-agent/haiku` timed out before the initial
response and remains unverified. No provider response bodies or credentials are
logged. Billing and every configured model aren't checked.

`TestBootstrapRefreshesExpiredOAuthForConcurrentChildren` starts with expired
fixture credentials and uses Bootstrap's actual file store and OpenAI OAuth
refresh adapter. The token HTTP endpoint is redirected to loopback, but the
OAuth request, token parser, per-provider refresh admission, persistence, and
runtime credential resolution remain production code. Two concurrent children
receive the refreshed token, exactly one refresh occurs, and a separate store
reads the rotated credentials. No real account tokens are expired or rotated.

The native subprocess check verifies load, explicit unscoped-call rejection,
successful live scoped delegation before and after staged reload, parent
identity, and shutdown through the fixed Tau manager. It temporarily links the
configured credentials and models into an isolated configuration directory;
no credential values are logged. Without the live-model variable, it verifies
scoped dispatch reaches agent loading rather than calling a provider.

## Executable host checks

```sh
(cd ../tau && go build -o /tmp/tau-subagent-host ./cmd/tau)
go build -o tau-subagent ./cmd/tau-subagent
python3 scripts/verify-hosts.py \
  --tau /tmp/tau-subagent-host --plugin "$PWD/tau-subagent"
```

These checks passed using a local scripted OpenAI-completions SSE provider, the
real host/plugin executables, isolated temporary configuration, and no live
credentials:

- CLI text mode renders delegated final output and tool results. It doesn't
  render progress events, matching its existing event-printer implementation.
- CLI JSON and RPC emit the child's progress and final result.
- RPC retrieves successful completed background output by run ID.
- RPC foreground interrupt and background explicit cancellation close an HTTP
  request the fixture has already received.
- RPC parent switching, named plugin reload, and shutdown close that observed
  child request and persist cancelled metadata. Replacement sessions cannot
  retrieve the previous parent's result.
- PTY TUI output contains the child's progress before the fixture releases its
  final response, and then contains the delegated final result. The fixture
  answers terminal cursor-position queries without a display server.

The script checks named `/reload tau-subagent` to force replacement. An ordinary
reload of unchanged binaries doesn't need to restart the plugin or cancel work.
PTY checks establish emitted terminal text, not pixel-perfect rendering or
behavior in every terminal emulator. They don't exercise interactive TUI
background management or TUI-specific switch/cancel/reload keyboard paths. RPC
supplies lifecycle process coverage; the default in-process tests cover shared
ownership and cancellation. No Xvfb or display server is used.

## Deferred work

- Diagnose the Claude Agent live timeout if that provider is required.
- Check WebSocket-specific cancellation and real-account OAuth refresh separately
  if those are release requirements. Controlled OAuth refresh is covered.
- Add interactive TUI background-management and keyboard lifecycle checks if
  those paths are needed beyond RPC lifecycle and PTY output verification.
- Keep automatic completion messages disabled until delivery can atomically
  address or reject the originating session and admission/rendering/duplicate
  behavior has tests.
- Keep parallel convenience APIs, workflow scripts, worktrees, and budgets out
  until a concrete need justifies them.

## Quota wait handling

Children now decline structured quota waits by default, return a failed run with
safe provider/reset metadata, cancel the private child context, drain events,
and release the shared concurrency slot. Ordinary transient retries are unchanged.
Agents can explicitly set `wait_for_quota: true`; that wait stays cancellable.

- Red regression: the production runner consumed a one-second caller deadline
  when a fixture provider reported a quota reset one hour away.
- Green coverage: early return without retry, next-run slot reuse, explicit wait
  cancellation, invalid/missing reset timestamps, frontmatter validation,
  foreground and background RPC results, and defensive quota snapshot copying.
- Live Claude: `claude-agent/haiku` reported a quota reset at
  `2026-11-12T14:00:00Z`. The quota-specific smoke check returned in 0.77 seconds,
  confirming the earlier timeout was a quota wait rather than a slow response.
  Run against a quota-exhausted account with:

  ```sh
  TAU_SUBAGENT_LIVE_MODEL=claude-agent/haiku TAU_SUBAGENT_EXPECT_QUOTA=1 \
    go test ./internal/subagent -run '^TestLiveProviderSmoke$' -v -count=1
  ```

Quota failure is not a continuation handle. Child histories remain ephemeral;
persisting/resuming them is deliberately not part of this change.

Final gates for this change passed: `go test ./...`,
`go test -race -count=20 ./...`, `go vet ./...`, `golangci-lint run ./...`
(0 issues), plugin build, `git diff --check`, and all 11 executable-host
CLI/JSON/RPC/TUI checks in `scripts/verify-hosts.py`.
