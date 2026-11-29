# Verification status

Steps 1–5 of the implementation plan are implemented. Deterministic tests and
selected executable-host checks cover foreground/background delegation, opt-in
completion delivery, and parallel convenience calls. Tau revision `0f0156ccf040fbd92e27e7f04f9cf0a2c5d716e4` fixes the host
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
| Explicit tool allowlist; read-only selection; no recursive plugin or MCP discovery; explicit global/project safety context | `TestAgentDefinitions`, `TestFailuresAreObservable`, `TestBootstrapExcludesImplicitResources` |
| Restart metadata marks interruption and unavailable output; bounded retention and queue | `TestRestartMetadata`, `TestRetentionAndLookupRaces`, `TestBackgroundQueueIsBounded` |
| Exclusive metadata ownership with safe staged replacement | `TestMetadataHasOneOwner`, `TestStagedReplacementDefersMetadataOwnership` |
| Concurrent construction, execution, cancellation, lookup and shutdown | Race-enabled suite, repeated 20 times |
| Automatic completion turn admission, rendering and duplicate delivery | `TestScopedHostCompletionStartsOrJoinsTurn` in Tau; `TestCompletionDeliveryOnceAndRetrievalFallback`; executable RPC/PTY checks |
| Parallel convenience shares run ownership, concurrency and cancellation | `TestParallelDelegationSharesLifecycle`, `TestBackgroundParallelReturnsIndependentManagementHandles`; executable CLI JSON batch |

A staged instance starts in standby when the metadata file is locked. It doesn't
read or write the live snapshot, including on lifecycle events or shutdown.
Delegation and management calls retry exclusive ownership; after handoff they
restore the previous owner's final metadata. Independent Tau hosts use separate PID-scoped paths under the same configuration
directory; only reload generations within one host coordinate file ownership.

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
cancellation assertion. The initial `claude-agent/haiku` check timed out on a quota wait; the quota-specific
check below now verifies early return and reset metadata. Successful generation
and mid-generation cancellation remain unverified on that exhausted account. No provider response bodies or credentials are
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

- Check WebSocket-specific cancellation and real-account OAuth refresh separately
  if those are release requirements. Controlled OAuth refresh is covered.
- Add interactive TUI background-management and keyboard lifecycle checks if
  those paths are needed beyond RPC lifecycle and PTY output verification.
- Workflow scripts, worktrees, budgets, dashboards, and resumable children are
  outside the required scope; no follow-on implementation is assumed.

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

## Completion and parallel plan closure

Tau revision `51a950ec602aedd73f02039380ceb4149d906516` adds an explicitly
addressed host RPC. The SDK captures a matching session object or rejects the
request; it never substitutes a replacement after a switch. A separate RPC name
ensures older hosts fail closed instead of ignoring a new protobuf field.
`TestScopedCustomDeliveryCapturedBeforeSwitchKeepsOrigin` holds delivery after
capture while creating a replacement. `TestScopedHostCustomDeliveryRejectsReplacement`
checks rejection when the switch wins. `TestScopedHostCompletionStartsOrJoinsTurn`
checks idle startup, busy follow-up, observer publication, and one custom message.

The plugin opts in through `notify`, attempts delivery once without retry, and
keeps explicit retrieval after either delivery success or failure. Registry tests
cover suppressed notifications on parent switch and delivery-failure fallback.
Notification state and payloads are not replayed after restart. A timeout is an
ambiguous acknowledgement, not evidence of model processing or non-delivery.

The executable script now has 14 checks, including a real parallel tool call,
RPC idle completion with exactly one custom event and a triggered response,
explicit result retrieval afterward, and PTY completion/response rendering.
CLI text/JSON remain foreground output checks, not automatic wakeup guarantees
for a process that exits after its initial turn. Busy turn admission is covered
at Tau's host/SDK boundary rather than inferred from idle rendering.

Parallel batches validate all inputs before admission and preserve input order.
They reuse independent run IDs, ownership, slot limits, progress, cancellation,
and retrieval. Per-item admission failures remain visible; batches are not
transactions. Tests cover foreground overlap and background launch-context
independence with wrong-owner cancellation rejection.

Tau gates pass: full tests, vet, lint; plugin and TUI package races ×10; focused
SDK custom/scoped delivery races ×10; shim tests (52) and typecheck. Evidence is
in Tau's `tmp/subagent-completion-*` logs. Single-process full SDK repetition has
the previously recorded unrelated provider-registry pollution; focused repeats
avoid claiming that broader gate. Plugin tests, race ×20, vet, lint and build
pass. Workflow scripts, worktrees, budgets and richer UI are conditional extras,
not missing acceptance criteria. No resumable-child feature was added.

## Agent discovery regression

The live parent initially guessed `general` because registration described
`agent` only as a string. `TestRegistrationAdvertisesConfiguredAgents` first
failed on that unconstrained schema. Both single and parallel registration now
advertise the validated user definitions as an enum, with name/description
metadata. Unknown-agent errors list available names. Missing directories report
no configured agents rather than implying a built-in default; malformed agent
files fail registration explicitly. New definitions appear on registration
refresh (reload the plugin to refresh the host's cached tool schema).

Tests, race ×20, vet, lint, build and all 14 executable checks passed. The updated
binary was atomically copied into `~/.tau/agent/extensions/tau-subagent/`. A live
MiniMax parent given the original generic request selected `researcher` on its
first call without filesystem discovery, and the child returned `hi`. The first
verification script inspected `args` instead of the host event's `input` field;
a subsequent fresh run confirmed first-call selection, but its child execution
was blocked by the metadata lock held by another active plugin instance. That
lock failure is not counted as successful execution. The preceding inspected
live run did return `hi`. Further live checks must use the existing parent or
wait for its plugin to release metadata ownership.

## Per-call model override

`subagent.model` and each `subagent_parallel.tasks[].model` accept an optional
fully qualified provider/model override. `TestPerCallModelOverride` first failed
because the production tool decoder rejected the new `model` field. It now
checks foreground/background and single/parallel execution through the SDK,
alternate-provider credential selection, preserved prompt and tool policy, and
an unchanged default on a subsequent omitted-model call. Registration tests
assert the advertised model field. Invalid empty, unqualified, whitespace, and
wrong-type overrides are rejected; an unknown qualified model fails instead of
silently reverting to the agent default. Provider fallback remains explicit.

Gates passed: full tests, race ×20, vet, lint (0 issues), build, diff check, and
all 14 executable-host checks. The installed extension binary was replaced
atomically. No additional live-provider call was launched against the shared
metadata path while the user's existing host may own it; cross-provider behavior
is verified with production SDK execution and deterministic provider fixtures.

## Safety instruction loading

The earlier isolation policy disabled AGENTS.md as well as implicit executable
resources. That was incorrect: independent children still need global and
working-directory safety instructions. Tau revision
`3011f23515c6bd5a276283eadd6cc0aa6b8b030b` adds an instance-local
`ContextFilesDir` for global instructions only. Bootstrap supplies the original
config directory; Runner enables Tau's existing context loader while keeping
plugins, MCP, skills, project settings, and implicit SYSTEM/APPEND prompts out.

`TestChildrenLoadGlobalAndProjectSafetyInstructions` first failed with all global,
ancestor, project, and local markers missing from the provider prompt. It now
asserts every marker on successive children and excludes lower-priority and
implicit prompt files. `TestUnreadableSafetyInstructionsRejectChildBeforeProvider`
checks invalid global and project AGENTS.md read paths fail before provider work.
The SDK regression checks original global context, project context, and prompt
reload independently of the private config directory.

The executable host script now asserts global and project context markers in
**every child HTTP request**; all 14 CLI/RPC/PTY checks pass. Full plugin tests,
race ×20, vet, lint and build pass. Tau full tests/vet/lint and focused context
races ×10 pass (`tmp/subagent-context-*`). A missing temporary host executable was
rebuilt by path before rerunning executable checks. No display server or Xvfb was
started. The installed plugin was atomically replaced. Existing plugin processes
must be reloaded or restarted to receive this fix. Context inclusion cannot
ensure obedience by a model; tool permissions remain the enforcement boundary.

## Preferred model lists and retry suggestions

Agent frontmatter accepts bounded `alternative_models`. Provider-error and quota
results return registry-resolvable `retry_models`, omitting duplicates and the
attempted model. A structured quota event additionally excludes candidates on
its exhausted provider. An explicit override retains the original default as a
candidate without modifying the definition. Suggestions are advisory: no calls,
credential refresh, quota probes, or automatic fallback are performed for them.

`TestProviderFailureSuggestsConfiguredModels` first failed because the parser
rejected `alternative_models`. It now verifies the user's four model identifiers,
ordering, duplicate removal, and unknown-catalog filtering. Additional tests
check quota-provider exclusion, no suggestions on success/tool error/cancellation,
foreground and background plain-text/structured visibility, snapshot independence,
input bounds, and retention of the default across overrides. A quota fixture's
provider is the active fixture model's provider, not the concrete error type;
the same-provider regression was corrected to assert against that real SDK event.

Full tests, race ×20, vet, lint and all 14 executable checks pass. The live
`zai/glm-5.3-flash` smoke passed response, six usage fields, and cancellation after
observed SSE response bytes (22.54 seconds). The installed researcher default is
now Z.ai with MiniMax-M3.1-Flash, gpt-6-luna and Claude Haiku 5.5 as alternatives.
No claim is made that those alternatives have usable quota; Claude wasn't called.

## Read-only role profiles

Added planner, reviewer, and general definitions in `examples/agents/` and copied
them into `~/.tau/agent/agents/` without replacing existing definitions. Their
allowlists are exactly read/grep/find/ls, with Z.ai GLM-5.3-Flash and the existing
three-provider retry shortlist. No shell-capable worker was installed.

`TestBundledReadOnlyAgentProfiles` loads the actual Markdown through the production
parser, checks capabilities/model metadata and instruction-hierarchy wording, and
asserts both delegation registrations advertise all three profiles. Full tests,
race ×20, vet and lint pass. Installed copies match the repository definitions.
No additional live-provider task was launched against the user's shared run
registry; these checks verify configuration and registration, not subjective role
quality. Existing hosts need a plugin reload to refresh their cached schema.

## Coding profile

Added `examples/agents/coder.md` with Claude Opus 5.5 as default and GPT-6.1 Sol
as the sole preferred alternative. Its allowlist adds write/edit to the inspection
tools but excludes bash. The prompt requires loaded global/project instructions,
preservation of unrelated work, and explicit reporting of unrun validation.
`TestBundledCoderProfile` parses the actual definition and verifies model choices,
tool boundaries, prompt requirements, and registration discovery. Full tests,
race ×20, vet and lint pass. The profile was installed without overwriting an
existing file; no live coding task was launched or shell access enabled.

## Host-local registries and live coder retry

The live coder call exposed an incorrect config-global metadata lock. Independent
Tau hosts must each own a plugin and registry. `MetadataPath` now scopes run
metadata by the spawning host PID; staged reloads within that host still share
one host-local path. The legacy global snapshot is neither read nor modified.
`TestIndependentHostsShareConfigurationWithoutRegistryContention` first failed
because the second host's registry couldn't execute. It now passes. The executable
script starts two RPC hosts on the same config, delegates and retrieves from both,
then reloads one and verifies host-local metadata restoration while its sibling
retains its in-memory result. All 15 executable checks pass, alongside tests,
race ×20, vet, lint and build. Old PID-scoped metadata is not garbage-collected;
a full host restart normally starts a fresh namespace, and PID reuse can restore
old lifecycle records (never prior output or history).

Before this fix, the direct tool call here was blocked before provider execution
by another live Tau instance. Without stopping it, a temporary isolated executable
check used the installed coder definition and actual credentials. Opus returned
a quota error with reset timing and the plain-text Sol retry hint. The parent
made a second call explicitly selecting `openai-codex/gpt-6.1-sol`; it succeeded
with `CODER_FALLBACK_OK`. The temporary test directory was removed. A missing
temporary host executable was rebuilt by path first. No automatic fallback or
shell-capable child was enabled.

## Status-area subagent counts

The plugin uses Host.UISetStatus with key `tau-subagent` to display host-wide
running/queued counts, clearing the message when idle. One reporter samples every
100 ms, coalesces unchanged states, and delivers outside registry locks under a
one-second deadline. It retries unsuccessful updates, retains a diagnostic for
logging, and attempts a final clear on cancellation. This is host activity, not
a session-addressed task list; no previous-session names, tasks, or output appear.

`TestStatusReportsRunningQueuedAndClears` first failed because no initial status
was delivered. It covers foreground running work, background queueing, queued
cancellation and idle clearing. Additional tests cover blocked delivery without
blocking shutdown, reporter termination clearing, transient-error retry, retained
diagnostics, and clearing after parent-switch cancellation. All tests, race ×20,
vet and lint pass. The executable PTY checks now hold foreground/background child
responses until the status-area count has appeared; both pass along with the
existing 15 checks, yielding 17 PASS checks. No Xvfb or display server is used.
The installed plugin is atomically replaced; existing hosts need a plugin reload.

## Background-default tool interface

The current `subagent` and `subagent_parallel` interfaces run in background by
default. `foreground:true` opts into waiting for a known-quick job. The former
`background` field is removed and rejected by strict decoding; callers must
refresh cached schemas. `notify` remains false by default and conflicts with
`foreground:true`. Both schemas recommend `notify:true` for background work,
explain idle wakeup/busy follow-up, and tell the parent to continue other work or
end its turn rather than repeatedly poll.

`TestDelegationDefaultsToBackgroundAndAdvertisesForeground` first failed on the
old schema for both tools. Four cases now verify omitted foreground with omitted
or explicit notify, prompt handle return while a controlled child remains
blocked, independence from launch cancellation, and the foreground/notification
conflict. Existing foreground output/progress/interrupt and background lifecycle,
quota, retry-model and parallel tests were migrated to the new interface.
Historical verification sections describe the interface used at that time.

Full Go tests, race count=20, vet, zero-issue lint, formatting and diff checks
pass. All 17 executable checks pass after rebuilding the plugin; RPC background
launch/notification fixtures omit `foreground` to exercise the real default,
while foreground output/progress/interrupt fixtures explicitly opt in. The
installed extension executable is atomically replaced; reload is required.

## Notification turn-yield guidance

Both delegation tools now explicitly tell the orchestrator that it must end its
turn to process completion notifications. Independent work can finish first;
polling status/result or sleeping to keep the turn open is discouraged. This is
a tool-instruction change, not a notification scheduling change. The schema
regression first failed for missing turn-yield guidance on both tools. README
instructions match. No new guarantee of model instruction compliance is implied.


## Steering completion delivery

This change supersedes the notification turn-yield guidance above. Completion
messages use session-addressed `DeliverAs: "steer"` with `TriggerTurn: true`.
Idle parents still start a turn. Working parents receive the result at the next
agent-loop boundary without ending their tool-driven run. In-flight model
responses and tool batches aren't interrupted.

Both tool schemas and the README describe steering and no longer require the
parent to end its turn. Guidance recommends independent work without duplicating
the delegated task, then reviewing completions before starting additional work.

The schema regression failed against the old turn-yield instructions. The added
`check_busy_notifications` executable regression held a parent provider response
open while releasing the child. Against the old plugin, it failed because host
state reported `follow_up: 1` and `steering: 0`. With steering delivery, it verifies
`steering: 1` and `follow_up: 0`, releases the parent, and checks that the next
response acknowledges the completion instead of finishing the parent's original
work. Exactly one custom notice arrives, and explicit result retrieval remains
available.

Validation passed: `go test ./...`, `go test -race -count=20 ./...`,
`go vet ./...`, `golangci-lint run ./...` (zero issues), and all 18 executable
host checks, including idle notifications
and PTY rendering. The host checks use a loopback provider without live
credentials, a display server, or offscreen rendering. Reload the rebuilt plugin
to activate delivery and refresh the host's cached tool schemas.

## Child session logs

Children are no longer ephemeral. Each run writes a Tau session file under
`<parent-id>.subagents/` beside the parent's file, linked by `parent_session`,
and reports `session_id` and `session_log`. This supersedes earlier statements
that tasks and outputs aren't persisted. No Tau change is required.

`log_test.go` covers placement and the parent link; recorded task, system prompt,
tool arguments, tool error, raw provider error, and model; success, setup
failure, running and queued cancellation; a parent with no file; unsafe parent
IDs; identity after restart; and absence from the child cwd's resume listing.

Validation passed: `go test ./...`, `go test -race -count=20 ./...`,
`go vet ./...`, `golangci-lint run ./...`, and the executable host checks,
including log creation for saved and unsaved parents.

Current Tau (`33676cc`) has removed `tau rpc`, so the full script can't run
against it. All checks passed against a host built from the last revision with
`tau rpc` (`42aab30~1`); the CLI and session-log checks also passed against
`33676cc`. RPC and TUI checks against the coordinated client weren't run.
