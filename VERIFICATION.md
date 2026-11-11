# Verification status

Steps 1–3 of the implementation plan have deterministic coverage in production
code. Host deployment is **blocked**, not release-ready, at Tau revision
`c5bc528cd1ac2b74b1da431b622f033eceea3ae6`.

## Host compatibility blocker

Tau's `agent/plugins/plugins.go`, `Manager.executeToolResult`, constructs a
`proto.ToolCall` without `SessionId`. This applies even when the manager has a
session ID provider and initializes the plugin with an originating session ID.
The subagent plugin rejects these calls with `originating session is required`.

`TestBuiltPluginHostSmoke` reproduces this through the built executable and the
actual Tau manager, before and after staged reload. It is a successful
**compatibility-rejection check**, not evidence of successful host delegation.
The in-process lifecycle test verifies actual SDK lifecycle events, but doesn't
exercise successful delegation through this broken manager dispatch path.

The prerequisite Tau change is generic: propagate the originating session ID
at tool-call dispatch and test dispatch racing a conversation switch. Do not
work around this by filling a missing ID from the plugin's active-parent state
or an unscoped host query. That could attribute a delayed call to a replacement
conversation. No sibling Tau files were changed during this audit.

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
  go test ./internal/subagent -run '^TestBuiltPluginHostSmoke$' -v -count=1
```

The live run loaded configured credentials, returned the expected response,
reported six usage fields, and settled cancellation. Cancellation is requested
one second after runner admission; the test doesn't assert that an upstream
request is already in flight. No credentials or provider response bodies are
logged. The test doesn't force token refresh, verify billing, or establish
compatibility with other providers.

The native subprocess check verifies load, explicit missing-ownership rejection,
staged reload, and shutdown through the pinned Tau manager. Successful CLI,
RPC, and TUI delegation, progress rendering, and host-mode cancellation remain
unverified until the session-ID propagation blocker is fixed. No display server
or Xvfb is used.

## Deferred work

- Fix and validate originating-session propagation in Tau before host deployment.
- Verify successful CLI/RPC/TUI delegation and progress rendering after that fix.
- Exercise OAuth refresh and provider-specific in-flight cancellation separately.
- Keep automatic completion messages disabled until delivery can atomically
  address or reject the originating session and admission/rendering/duplicate
  behavior has tests.
- Keep parallel convenience APIs, workflow scripts, worktrees, and budgets out
  until a concrete need justifies them.
