# Verification status

Steps 1–3 of the implementation plan have deterministic coverage in production
code. Tau revision `0f0156ccf040fbd92e27e7f04f9cf0a2c5d716e4` fixes the host
session-attribution blocker. Live delegation through the built native plugin
and SDK manager passed. CLI, RPC, and TUI rendering still need separate checks.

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
as rebuilding the plugin. The installed `tau` command was not replaced by this
change.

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

The live run loaded configured credentials, returned the expected response,
reported six usage fields, and settled cancellation. Cancellation is requested
one second after runner admission; the test doesn't assert that an upstream
request is already in flight. No credentials or provider response bodies are
logged. The test doesn't force token refresh, verify billing, or establish
compatibility with other providers.

The native subprocess check verifies load, explicit unscoped-call rejection,
successful live scoped delegation before and after staged reload, parent
identity, and shutdown through the fixed Tau manager. It temporarily links the
configured credentials and models into an isolated configuration directory;
no credential values are logged. Without the live-model variable, it verifies
scoped dispatch reaches agent loading rather than calling a provider.

Successful CLI, RPC, and TUI delegation, progress rendering, and host-mode
cancellation still need mode-specific checks. No display server or Xvfb is used.

## Deferred work

- Verify successful CLI/RPC/TUI delegation and progress rendering with a host built from the fixed revision.
- Exercise OAuth refresh and provider-specific in-flight cancellation separately.
- Keep automatic completion messages disabled until delivery can atomically
  address or reject the originating session and admission/rendering/duplicate
  behavior has tests.
- Keep parallel convenience APIs, workflow scripts, worktrees, and budgets out
  until a concrete need justifies them.
