package subagent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/losinggeneration/tau/ai"
	"github.com/losinggeneration/tau/ai/store"
	"github.com/losinggeneration/tau/sdk"
)

// The fixture provider is registered once per test, before concurrent runtime
// construction. Its clients share only the immutable script and channel gates.
type provider struct {
	api    string
	stream func(context.Context, *ai.Model, *ai.Context, ai.SimpleStreamOptions) (*ai.AssistantMessage, error)
}

func (p *provider) API() string   { return p.api }
func (p *provider) IsAlias() bool { return false }
func (p *provider) Capabilities() ai.Capabilities {
	return ai.Capabilities{Tools: true, Streaming: true}
}
func (p *provider) NewClient(*ai.Model) (ai.Client, error) { return &client{p}, nil }

type client struct{ provider *provider }

func (c *client) Complete(ctx context.Context, m *ai.Model, prompt *ai.Context, opts ...ai.Option) (*ai.AssistantMessage, error) {
	return c.provider.stream(ctx, m, ai.NormalizeContext(prompt), ai.ExtractSimpleStreamOptions(opts))
}

func (c *client) Stream(ctx context.Context, m *ai.Model, prompt *ai.Context, handler ai.EventHandler, opts ...ai.Option) error {
	message, err := c.Complete(ctx, m, prompt, opts...)
	if err != nil {
		return err
	}
	handler(ctx, ai.Start{Partial: ai.AssistantMessage{Role: "assistant"}})
	for i, block := range message.Content {
		if block.Type == ai.ContentBlockText {
			handler(ctx, ai.TextDelta{ContentIndex: i, Delta: block.Text, Partial: *message})
		}
	}
	handler(ctx, ai.Done{Reason: message.StopReason, Message: *message})
	return nil
}

func fixture(t *testing.T, script func(context.Context, *ai.Model, *ai.Context, ai.SimpleStreamOptions) (*ai.AssistantMessage, error)) *provider {
	t.Helper()
	// Test-wide bootstrap only: never change environment or registries per child.
	t.Setenv("TAU_CONFIG_DIR", t.TempDir())
	p := &provider{api: "subagent-probe-" + t.Name(), stream: script}
	ai.Register(p.api, p)
	t.Cleanup(func() { ai.Unregister(p.api) })
	return p
}

func deadline(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func newChild(t *testing.T, ctx context.Context, p *provider, name, cwd string, tools []string, credentials store.CredentialStore) sdk.Session {
	t.Helper()
	path := filepath.Join(t.TempDir(), "models.json")
	data, err := json.Marshal(ai.ModelRegistryFile{Providers: map[string]ai.ModelRegistryProvider{
		"probe": {API: p.api, Models: []ai.ModelRegistryModel{{ID: name, Reasoning: true, ContextWindow: 128_000, MaxTokens: 1024}}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	registry, err := ai.LoadModelRegistry(path)
	if err != nil {
		t.Fatal(err)
	}
	settings, err := ai.ParseSettings([]byte(`{"retry":{"enabled":false}}`))
	if err != nil {
		t.Fatal(err)
	}
	r, err := NewRunner(func(context.Context, string) (sdk.RuntimeOptions, error) {
		return sdk.RuntimeOptions{Settings: settings, ModelRegistry: registry, CredentialStore: credentials,
			SessionsDir: t.TempDir(), IgnoreEnv: true, Compaction: &sdk.CompactionSettings{Disabled: true}}, nil
	}, 2)
	if err != nil {
		t.Fatal(err)
	}
	child, err := r.openChild(ctx, Request{Agent: Agent{Name: name, Model: "probe/" + name, Prompt: "Identity: " + name, Thinking: "low", Tools: tools}, CWD: cwd})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := child.close(); err != nil {
			t.Error(err)
		}
	})
	if child.runtime.PluginManager() != nil {
		t.Fatal("child has plugins")
	}
	return child.session
}

func drain(t *testing.T, ctx context.Context, events <-chan sdk.Event) []sdk.Event {
	t.Helper()
	var result []sdk.Event
	for {
		select {
		case event, ok := <-events:
			if !ok {
				if len(result) == 0 || result[len(result)-1].Type != "session_end" {
					t.Fatal("stream closed without session_end")
				}
				return result
			}
			result = append(result, event)
		case <-ctx.Done():
			t.Fatalf("event stream did not settle: %v", ctx.Err())
		}
	}
}

func send(t *testing.T, ctx context.Context, session sdk.Session, text string) []sdk.Event {
	t.Helper()
	events, err := session.SendText(ctx, text)
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	return drain(t, ctx, events)
}

func textMessage(text string) *ai.AssistantMessage {
	return &ai.AssistantMessage{Role: "assistant", StopReason: ai.StopReasonStop,
		Content: []ai.ContentBlock{{Type: ai.ContentBlockText, Text: text}}}
}

func toolMessage(name, path string) *ai.AssistantMessage {
	args, _ := json.Marshal(map[string]string{"path": path}) // strings always marshal
	return &ai.AssistantMessage{Role: "assistant", StopReason: ai.StopReasonToolUse,
		Content: []ai.ContentBlock{{Type: ai.ContentBlockToolCall, ID: "fixture-call", Name: name, Arguments: args}}}
}

func credentialStore(t *testing.T) store.CredentialStore {
	t.Helper()
	credentials := store.NewMemoryBackend(store.Options{})
	if err := credentials.Set(t.Context(), "probe", ai.Credential{Type: "api_key", APIKey: "fixture-key"}); err != nil {
		t.Fatal(err)
	}
	return credentials
}

func assertSuccess(t *testing.T, events []sdk.Event, output string) {
	t.Helper()
	var final string
	for _, event := range events {
		payload, _ := event.Payload.(map[string]any)
		if event.Type == "error" || event.Type == "tool_result" && payload["is_error"] == true {
			t.Errorf("unexpected failure: %+v", event)
		}
		if event.Type == "message_end" && payload["role"] == "assistant" {
			final, _ = payload["content"].(string)
		}
	}
	if final != output {
		t.Errorf("final output = %q, want %q", final, output)
	}
}

func TestConcurrentSessionIsolation(t *testing.T) {
	ctx := deadline(t)
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	a, b := make(chan struct{}), make(chan struct{})
	p := fixture(t, func(ctx context.Context, model *ai.Model, prompt *ai.Context, options ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		name, other, tool := "alpha", "beta", "read"
		arrived, peer := a, b
		if model.ID == "beta" {
			name, other, tool, arrived, peer = "beta", "alpha", "ls", b, a
		}
		if options.APIKey != "fixture-key" || options.Reasoning != ai.ReasoningLow {
			return nil, fmt.Errorf("wrong request options for %s", name)
		}
		system := ai.CurrentSystemMessage(prompt.Messages)
		if system == nil || !strings.Contains(ai.CurrentSystemPrompt(prompt.Messages), "Identity: "+name) || strings.Contains(ai.CurrentSystemPrompt(prompt.Messages), "Identity: "+other) {
			return nil, fmt.Errorf("prompt leaked for %s", name)
		}
		var names []string
		for _, declaration := range system.ToolsAdded {
			names = append(names, declaration.Name)
		}
		if !slices.Equal(names, []string{tool}) {
			return nil, fmt.Errorf("tools for %s = %v", name, names)
		}
		var users, results []string
		for _, message := range prompt.Messages {
			text := messageText(message)
			if strings.Contains(text, other+"-task") || strings.Contains(text, other+"-followup") || strings.Contains(text, other+"-result") {
				return nil, fmt.Errorf("history leaked for %s", name)
			}
			if message.Role == "user" {
				users = append(users, text)
			}
			if message.ToolCallID != "" {
				results = append(results, text)
			}
		}
		if len(users) == 1 && len(results) == 0 {
			close(arrived)
			select {
			case <-peer:
			case <-ctx.Done():
				return nil, fmt.Errorf("children did not overlap: %w", ctx.Err())
			}
			path := "marker.txt"
			if tool == "ls" {
				path = "."
			}
			return toolMessage(tool, path), nil
		}
		if len(results) != 1 || !strings.Contains(results[0], name+"-marker") || strings.Contains(results[0], other+"-marker") {
			return nil, fmt.Errorf("tool ran in wrong directory for %s: %v", name, results)
		}
		if len(users) == 2 && !slices.Equal(users, []string{name + "-task", name + "-followup"}) {
			return nil, fmt.Errorf("wrong history for %s: %v", name, users)
		}
		return textMessage(name + "-result"), nil
	})
	credentials := credentialStore(t)
	t.Run("children", func(t *testing.T) {
		for _, name := range []string{"alpha", "beta"} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				dir := t.TempDir()
				if err := os.WriteFile(filepath.Join(dir, "marker.txt"), []byte(name+"-marker"), 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(dir, name+"-marker"), nil, 0o600); err != nil {
					t.Fatal(err)
				}
				tool := "read"
				if name == "beta" {
					tool = "ls"
				}
				session := newChild(t, ctx, p, name, dir, []string{tool}, credentials)
				assertSuccess(t, send(t, ctx, session, name+"-task"), name+"-result")
				assertSuccess(t, send(t, ctx, session, name+"-followup"), name+"-result")
			})
		}
	})
	if now, err := os.Getwd(); err != nil || now != cwd {
		t.Fatalf("process cwd changed: %q, %v", now, err)
	}
}

func messageText(message ai.Message) string {
	if text, ok := message.ContentString(); ok {
		return text
	}
	var text strings.Builder
	for _, block := range message.ContentBlocks() {
		text.WriteString(block.Text)
	}
	return text.String()
}

func TestCancellationIsIndependent(t *testing.T) {
	parent := deadline(t)
	cancelledCtx, cancel := context.WithCancel(parent)
	defer cancel()
	started, survivorStarted, released := make(chan struct{}), make(chan struct{}), make(chan struct{})
	p := fixture(t, func(ctx context.Context, model *ai.Model, _ *ai.Context, _ ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		if model.ID == "cancelled" {
			close(started)
			<-ctx.Done()
			return nil, ctx.Err()
		}
		close(survivorStarted)
		select {
		case <-released:
			return textMessage("survivor-result"), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	credentials := credentialStore(t)
	victim := newChild(t, parent, p, "cancelled", t.TempDir(), []string{"read"}, credentials)
	survivor := newChild(t, parent, p, "survivor", t.TempDir(), []string{"ls"}, credentials)
	victimEvents, err := victim.SendText(cancelledCtx, "cancel me")
	if err != nil {
		t.Fatal(err)
	}
	survivorEvents, err := survivor.SendText(parent, "keep working")
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-parent.Done():
		t.Fatal("victim did not start")
	}
	select {
	case <-survivorStarted:
	case <-parent.Done():
		t.Fatal("survivor did not start")
	}
	cancel()
	events := drain(t, parent, victimEvents)
	end, _ := events[len(events)-1].Payload.(map[string]any)
	if end["aborted"] != true {
		t.Errorf("cancelled session did not report aborted: %+v", end)
	}
	if parent.Err() != nil {
		t.Fatalf("parent was cancelled: %v", parent.Err())
	}
	close(released)
	assertSuccess(t, drain(t, parent, survivorEvents), "survivor-result")
}

func TestFailuresAreObservable(t *testing.T) {
	for _, failure := range []string{"provider", "tool", "denied-tool"} {
		t.Run(failure, func(t *testing.T) {
			ctx := deadline(t)
			var calls atomic.Int32
			p := fixture(t, func(_ context.Context, _ *ai.Model, _ *ai.Context, _ ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
				if failure == "provider" {
					return nil, errors.New("fixture provider failure")
				}
				if calls.Add(1) == 1 {
					if failure == "denied-tool" {
						message := toolMessage("write", "must-not-exist.txt")
						message.Content[0].Arguments = json.RawMessage(`{"path":"must-not-exist.txt","content":"forbidden"}`)
						return message, nil
					}
					return toolMessage("read", "missing.txt"), nil
				}
				return textMessage("recovered"), nil
			})
			dir := t.TempDir()
			session := newChild(t, ctx, p, failure, dir, []string{"read"}, credentialStore(t))
			events := send(t, ctx, session, "fail visibly")
			found := false
			for _, event := range events {
				payload, _ := event.Payload.(map[string]any)
				if failure == "provider" {
					found = found || event.Type == "error" && strings.Contains(fmt.Sprint(payload["message"]), "fixture provider failure")
				} else {
					found = found || event.Type == "tool_result" && payload["is_error"] == true
				}
			}
			if !found {
				t.Fatalf("%s failure missing from events: %+v", failure, events)
			}
			if _, err := os.Stat(filepath.Join(dir, "must-not-exist.txt")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("denied tool mutated filesystem: %v", err)
			}
		})
	}
}

func TestProviderFailureIsIndependent(t *testing.T) {
	ctx := deadline(t)
	failed, healthy := make(chan struct{}), make(chan struct{})
	p := fixture(t, func(ctx context.Context, model *ai.Model, _ *ai.Context, _ ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		arrived, peer := failed, healthy
		if model.ID == "healthy" {
			arrived, peer = healthy, failed
		}
		close(arrived)
		select {
		case <-peer:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if model.ID == "failed" {
			return nil, errors.New("fixture provider failure")
		}
		return textMessage("healthy-result"), nil
	})
	credentials := credentialStore(t)
	t.Run("children", func(t *testing.T) {
		for _, name := range []string{"failed", "healthy"} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				session := newChild(t, ctx, p, name, t.TempDir(), []string{"read"}, credentials)
				events := send(t, ctx, session, "run independently")
				if name == "healthy" {
					assertSuccess(t, events, "healthy-result")
					return
				}
				if !slices.ContainsFunc(events, func(event sdk.Event) bool { return event.Type == "error" }) {
					t.Fatal("provider failure missing from events")
				}
			})
		}
	})
	if ctx.Err() != nil {
		t.Fatalf("provider failure cancelled parent: %v", ctx.Err())
	}
}

func fixtureRunner(t *testing.T, p *provider, limit int) *Runner {
	t.Helper()
	path := filepath.Join(t.TempDir(), "models.json")
	data, err := json.Marshal(ai.ModelRegistryFile{Providers: map[string]ai.ModelRegistryProvider{"probe": {API: p.api, Models: []ai.ModelRegistryModel{{ID: "worker", ContextWindow: 128000}}}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	credentials := credentialStore(t)
	r, err := NewRunner(func(context.Context, string) (sdk.RuntimeOptions, error) {
		registry, err := ai.LoadModelRegistry(path)
		if err != nil {
			return sdk.RuntimeOptions{}, err
		}
		settings, err := ai.ParseSettings([]byte(`{"retry":{"enabled":false}}`))
		return sdk.RuntimeOptions{Settings: settings, ModelRegistry: registry, CredentialStore: credentials, IgnoreEnv: true, Compaction: &sdk.CompactionSettings{Disabled: true}}, err
	}, limit)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := r.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	return r
}

func fixtureRequest(t *testing.T) Request {
	t.Helper()
	return Request{Agent: Agent{Name: "worker", Model: "probe/worker", Tools: []string{"read"}, Prompt: "You are a worker."}, Task: "work", CWD: t.TempDir()}
}

func TestRunnerForeground(t *testing.T) {
	ctx := deadline(t)
	p := fixture(t, func(context.Context, *ai.Model, *ai.Context, ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		message := textMessage(strings.Repeat("é", maxOutputBytes))
		message.Usage = ai.Usage{Input: 2, Output: 3, TotalTokens: 5}
		return message, nil
	})
	r := fixtureRunner(t, p, 2)
	result, err := r.Run(ctx, fixtureRequest(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Truncated || len(result.Output) > maxOutputBytes || !strings.HasSuffix(result.Output, "[truncated]") {
		t.Fatalf("output not bounded: %d", len(result.Output))
	}
	if result.Usage["totalTokens"] != float64(5) {
		t.Fatalf("missing usage: %+v", result)
	}
	if _, ok := result.Usage["cost_usd"]; ok {
		t.Fatal("invented cost")
	}
}

func TestRunnerCancellationQueueAndShutdown(t *testing.T) {
	ctx := deadline(t)
	started := make(chan struct{}, 4)
	var calls atomic.Int32
	p := fixture(t, func(ctx context.Context, _ *ai.Model, _ *ai.Context, _ ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		calls.Add(1)
		started <- struct{}{}
		<-ctx.Done()
		return nil, ctx.Err()
	})
	r := fixtureRunner(t, p, 1)
	req := fixtureRequest(t)
	first := make(chan error, 1)
	go func() { _, err := r.Run(ctx, req, nil); first <- err }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("first did not start")
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := r.Run(cancelled, req, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled request: %v", err)
	}
	queued := make(chan error, 1)
	go func() { _, err := r.Run(ctx, req, nil); queued <- err }()
	if err := r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	for _, done := range []chan error{first, queued} {
		select {
		case err := <-done:
			if err == nil {
				t.Fatal("shutdown run succeeded")
			}
		case <-ctx.Done():
			t.Fatal("shutdown did not settle")
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("queued provider started: %d calls", calls.Load())
	}
	if _, err := r.Run(ctx, req, nil); err == nil {
		t.Fatal("launch admitted after shutdown")
	}
}

func TestRunnerFailures(t *testing.T) {
	for _, kind := range []string{"provider", "tool"} {
		t.Run(kind, func(t *testing.T) {
			var calls atomic.Int32
			p := fixture(t, func(context.Context, *ai.Model, *ai.Context, ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
				if kind == "provider" {
					return nil, errors.New("provider unavailable")
				}
				if calls.Add(1) == 1 {
					return toolMessage("read", "missing"), nil
				}
				return textMessage("recovered"), nil
			})
			r := fixtureRunner(t, p, 1)
			if _, err := r.Run(deadline(t), fixtureRequest(t), nil); err == nil {
				t.Fatal("failed run returned success")
			}
		})
	}
}

func TestRunnerSlowProgressCancellation(t *testing.T) {
	ctx := deadline(t)
	started := make(chan struct{})
	var calls atomic.Int32
	p := fixture(t, func(ctx context.Context, _ *ai.Model, _ *ai.Context, _ ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		if calls.Add(1) <= 30 {
			return toolMessage("read", "marker"), nil
		}
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	r := fixtureRunner(t, p, 1)
	req := fixtureRequest(t)
	if err := os.WriteFile(filepath.Join(req.CWD, "marker"), []byte("data"), 0o600); err != nil {
		t.Fatal(err)
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	var joined atomic.Bool
	go func() {
		_, err := r.Run(runCtx, req, func(ctx context.Context, _ string) { <-ctx.Done(); joined.Store(true) })
		done <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("slow progress blocked provider")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, ErrCancelled) {
			t.Fatalf("expected cancellation: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("slow progress blocked cancellation")
	}
	if !joined.Load() {
		t.Fatal("progress delivery was not joined")
	}
}

func TestCollectBoundsAndMissingEnd(t *testing.T) {
	events := make(chan sdk.Event, 3)
	events <- sdk.Event{Type: "error", Payload: map[string]any{"message": strings.Repeat("x", 10000)}}
	events <- sdk.Event{Type: "error", Payload: map[string]any{"message": "another"}}
	close(events)
	_, err := collect(events, func(string) {}, func() {}, false)
	if err == nil || len(err.Error()) > maxProgressBytes+100 {
		t.Fatalf("unbounded failure: %v", err)
	}
}

type failingSession struct {
	sdk.Session
	cause error
}

func (s failingSession) Close(context.Context) error { return s.cause }

type failingRuntime struct {
	sdk.Runtime
	cause error
}

func (r failingRuntime) Close(context.Context) error { return r.cause }

func TestCleanupPreservesFailures(t *testing.T) {
	sessionErr, runtimeErr := errors.New("session close failed"), errors.New("runtime close failed")
	c := child{session: failingSession{cause: sessionErr}, runtime: failingRuntime{cause: runtimeErr}}
	err := c.close()
	if !errors.Is(err, sessionErr) || !errors.Is(err, runtimeErr) {
		t.Fatalf("cleanup lost errors: %v", err)
	}
}

func TestRunnerShutdownTimeout(t *testing.T) {
	ctx := deadline(t)
	started, release := make(chan struct{}), make(chan struct{})
	p := fixture(t, func(context.Context, *ai.Model, *ai.Context, ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		close(started)
		<-release
		return textMessage("late"), nil
	})
	r := fixtureRunner(t, p, 1)
	req := fixtureRequest(t)
	done := make(chan error, 1)
	go func() { _, err := r.Run(ctx, req, nil); done <- err }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("child did not start")
	}
	expired, cancel := context.WithCancel(ctx)
	cancel()
	if err := r.Close(expired); !errors.Is(err, context.Canceled) {
		t.Fatalf("uncooperative run reported clean shutdown: %v", err)
	}
	close(release)
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("late run succeeded after shutdown")
		}
	case <-ctx.Done():
		t.Fatal("released child did not settle")
	}
	if err := r.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestConcurrentForegroundRuns(t *testing.T) {
	ctx := deadline(t)
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	p := fixture(t, func(ctx context.Context, _ *ai.Model, prompt *ai.Context, _ ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		entered <- struct{}{}
		select {
		case <-release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		var task string
		for _, m := range prompt.Messages {
			if m.Role == "user" {
				task = messageText(m)
			}
		}
		return textMessage(task + " result"), nil
	})
	r := fixtureRunner(t, p, 2)
	type outcome struct {
		result Result
		err    error
		want   string
	}
	results := make(chan outcome, 2)
	for _, task := range []string{"first", "second"} {
		req := fixtureRequest(t)
		req.Task = task
		go func() { result, err := r.Run(ctx, req, nil); results <- outcome{result, err, task + " result"} }()
	}
	for range 2 {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("foreground runs did not overlap")
		}
	}
	close(release)
	for range 2 {
		select {
		case got := <-results:
			if got.err != nil || got.result.Output != got.want {
				t.Fatalf("wrong result: %+v", got)
			}
		case <-ctx.Done():
			t.Fatal("runs did not finish")
		}
	}
}

// Opt in with a configured model. This exercises production credential loading;
// never copy credentials or provider response bodies into test logs.
func TestLiveProviderSmoke(t *testing.T) {
	model := os.Getenv("TAU_SUBAGENT_LIVE_MODEL")
	if model == "" {
		t.Skip("set TAU_SUBAGENT_LIVE_MODEL to run live provider checks")
	}
	originalConfig := os.Getenv("TAU_CONFIG_DIR")
	t.Cleanup(func() {
		if originalConfig == "" {
			if err := os.Unsetenv("TAU_CONFIG_DIR"); err != nil {
				t.Error(err)
			}
		} else if err := os.Setenv("TAU_CONFIG_DIR", originalConfig); err != nil {
			t.Error(err)
		}
	})
	_, options, cleanup, err := Bootstrap()
	if err != nil {
		t.Fatal("live configuration bootstrap failed")
	}
	t.Cleanup(func() {
		if err := cleanup(); err != nil {
			t.Error("private config cleanup failed")
		}
	})
	// Force HTTP streaming so cancellation follows observed response bytes.
	originalOptions := options
	options = func(ctx context.Context, cwd string) (sdk.RuntimeOptions, error) {
		opts, err := originalOptions(ctx, cwd)
		if err == nil {
			opts.Settings.Transport = "sse"
		}
		return opts, err
	}
	observed := make(chan struct{})
	var armed atomic.Bool
	var once sync.Once
	originalClient := http.DefaultClient
	client := *originalClient
	transport := client.Transport
	if transport == nil {
		transport = http.DefaultTransport
	}
	client.Transport = observedTransport{base: transport, observed: func() {
		if armed.Load() {
			once.Do(func() { close(observed) })
		}
	}}
	http.DefaultClient = &client
	t.Cleanup(func() { http.DefaultClient = originalClient })
	runner, err := NewRunner(options, 2)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	defer func() {
		closeCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if err := runner.Close(closeCtx); err != nil {
			t.Error("live runner cleanup failed")
		}
	}()
	req := Request{Agent: Agent{Name: "smoke", Model: model, Tools: []string{"read"}, Prompt: "Follow the task. Do not use tools."}, Task: "Reply only SUBAGENT_SMOKE_OK.", CWD: t.TempDir()}
	result, err := runner.Run(ctx, req, nil)
	if os.Getenv("TAU_SUBAGENT_EXPECT_QUOTA") == "1" {
		if !errors.Is(err, ErrQuotaLimited) || result.Quota == nil || result.Quota.ResetsAt == "" {
			t.Fatal("expected a quota failure with provider reset time")
		}
		t.Logf("live quota returned promptly; provider=%s resets_at=%s", result.Quota.Provider, result.Quota.ResetsAt)
		return
	}
	if err != nil {
		t.Fatal("live delegation failed; inspect provider configuration without exposing credentials")
	}
	if !strings.Contains(result.Output, "SUBAGENT_SMOKE_OK") {
		t.Fatal("live model did not return smoke marker")
	}
	t.Logf("live delegation succeeded; reported usage fields: %d", len(result.Usage))
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	if strings.HasPrefix(model, "claude-agent/") {
		t.Log("Claude Agent response checked; in-flight HTTP observer does not cover its subprocess transport")
		return
	}
	armed.Store(true)
	req.Task = "Write a very long, detailed explanation of how databases work, at least 10000 words."
	done := make(chan error, 1)
	go func() { _, err := runner.Run(runCtx, req, nil); done <- err }()
	select {
	case <-observed:
	case <-ctx.Done():
		t.Fatal("live provider did not deliver response bytes before deadline")
	}
	stop()
	select {
	case err := <-done:
		if !errors.Is(err, ErrCancelled) {
			t.Fatal("live run did not report cancellation")
		}
	case <-ctx.Done():
		t.Fatal("live cancellation did not settle")
	}
	t.Log("live provider cancellation settled after observed upstream response bytes")
}

func TestProviderErrorsAreNotEchoed(t *testing.T) {
	p := fixture(t, func(context.Context, *ai.Model, *ai.Context, ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		return nil, errors.New("upstream response included Authorization: Bearer fixture-secret")
	})
	runner := fixtureRunner(t, p, 1)
	_, err := runner.Run(deadline(t), fixtureRequest(t), nil)
	if err == nil || strings.Contains(err.Error(), "fixture-secret") {
		t.Fatalf("provider diagnostic escaped into run error: %v", err)
	}
}

type observedTransport struct {
	base     http.RoundTripper
	observed func()
}

func (t observedTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := t.base.RoundTrip(request)
	if err == nil && response.StatusCode >= 200 && response.StatusCode < 300 {
		response.Body = observedBody{ReadCloser: response.Body, observed: t.observed}
	}
	return response, err
}

type observedBody struct {
	io.ReadCloser
	observed func()
}

func (b observedBody) Read(buffer []byte) (int, error) {
	n, err := b.ReadCloser.Read(buffer)
	if n > 0 {
		b.observed()
	}
	return n, err
}

func TestQuotaWaitReturnsEarlyAndReleasesSlot(t *testing.T) {
	reset := time.Now().Add(time.Hour).Truncate(time.Second)
	var calls atomic.Int32
	p := fixture(t, func(context.Context, *ai.Model, *ai.Context, ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		if calls.Add(1) == 1 {
			return nil, &ai.ClaudeAgentUsageLimitError{Message: "fixture limit", ResetsAt: reset}
		}
		return textMessage("next task"), nil
	})
	runner := fixtureRunner(t, p, 1)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	req := fixtureRequest(t)
	result, err := runner.Run(ctx, req, nil)
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("quota wait consumed the caller deadline")
	}
	if err == nil || !strings.Contains(err.Error(), "quota") {
		t.Fatalf("expected quota failure: %v", err)
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(encoded), reset.UTC().Format(time.RFC3339)) {
		t.Fatalf("quota reset missing: %s", encoded)
	}
	if calls.Load() != 1 {
		t.Fatal("quota run retried before returning")
	}
	next, err := runner.Run(deadline(t), req, nil)
	if err != nil || next.Output != "next task" {
		t.Fatalf("quota wait retained slot: %+v %v", next, err)
	}
}

func TestExplicitQuotaWaitRemainsCancellable(t *testing.T) {
	var calls atomic.Int32
	p := fixture(t, func(context.Context, *ai.Model, *ai.Context, ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		calls.Add(1)
		return nil, &ai.ClaudeAgentUsageLimitError{Message: "fixture quota", ResetsAt: time.Now().Add(time.Hour)}
	})
	runner := fixtureRunner(t, p, 1)
	req := fixtureRequest(t)
	req.Agent.WaitForQuota = true
	ctx, cancel := context.WithCancel(deadline(t))
	defer cancel()
	waiting := make(chan struct{})
	var once sync.Once
	done := make(chan error, 1)
	go func() {
		_, err := runner.Run(ctx, req, func(context.Context, string) { once.Do(func() { close(waiting) }) })
		done <- err
	}()
	select {
	case <-waiting:
	case <-ctx.Done():
		t.Fatal("quota wait not reported")
	}
	select {
	case err := <-done:
		t.Fatalf("opted-in wait returned early: %v", err)
	default:
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, ErrCancelled) || errors.Is(err, ErrQuotaLimited) {
			t.Fatalf("explicit cancellation misclassified: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("explicit wait ignored cancellation")
	}
	if calls.Load() != 1 {
		t.Fatal("quota provider retried before reset")
	}
}

func TestQuotaMetadataRejectsInvalidReset(t *testing.T) {
	for _, reset := range []string{"", "not-a-time", "0001-01-01T00:00:00Z"} {
		events := make(chan sdk.Event, 2)
		events <- sdk.Event{Type: "usage_limit_wait", Payload: map[string]any{"provider": "probe", "resets_at": reset}}
		events <- sdk.Event{Type: "session_end", Payload: map[string]any{"aborted": true}}
		close(events)
		var declined bool
		result, err := collect(events, func(string) {}, func() { declined = true }, false)
		if !declined || !errors.Is(err, ErrQuotaLimited) || errors.Is(err, ErrCancelled) || result.Quota == nil || result.Quota.ResetsAt != "" {
			t.Fatalf("invalid reset not handled: %+v %v", result, err)
		}
	}
}

func TestProviderFailureSuggestsConfiguredModels(t *testing.T) {
	p := fixture(t, func(context.Context, *ai.Model, *ai.Context, ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		return nil, &ai.ClaudeAgentUsageLimitError{Message: "fixture quota", ResetsAt: time.Now().Add(time.Hour)}
	})
	runner := fixtureRunner(t, p, 1)
	definition := strings.Replace(validAgent, "thinking: low", "alternative_models: [probe/worker, zai/glm-5.3-flash, minimax/MiniMax-M3.1-Flash, openai-codex/gpt-6-luna, claude-agent/claude-haiku-5-5, zai/glm-5.3-flash, unknown/not-a-model]", 1)
	a, err := ParseAgent([]byte(definition))
	if err != nil {
		t.Fatal(err)
	}
	a.Model = "probe/worker"
	req := fixtureRequest(t)
	req.Agent = a
	result, err := runner.Run(deadline(t), req, nil)
	if !errors.Is(err, ErrQuotaLimited) {
		t.Fatalf("expected quota failure: %v", err)
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	var payload struct {
		RetryModels []string `json:"retry_models"`
	}
	if err := json.Unmarshal(encoded, &payload); err != nil {
		t.Fatal(err)
	}
	want := []string{"zai/glm-5.3-flash", "minimax/MiniMax-M3.1-Flash", "openai-codex/gpt-6-luna", "claude-agent/claude-haiku-5-5"}
	if !slices.Equal(payload.RetryModels, want) {
		t.Fatalf("retry choices: %s", encoded)
	}
}

func TestRetrySuggestionsOnlyForProviderFailures(t *testing.T) {
	for _, kind := range []string{"provider", "success", "tool", "cancel"} {
		t.Run(kind, func(t *testing.T) {
			var calls atomic.Int32
			p := fixture(t, func(ctx context.Context, _ *ai.Model, _ *ai.Context, _ ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
				switch kind {
				case "provider":
					return nil, errors.New("provider denied request")
				case "tool":
					if calls.Add(1) == 1 {
						return toolMessage("read", "missing-file"), nil
					}
					return textMessage("recovered"), nil
				case "cancel":
					<-ctx.Done()
					return nil, ctx.Err()
				default:
					return textMessage("done"), nil
				}
			})
			req := fixtureRequest(t)
			req.Agent.AlternativeModels = []string{"zai/glm-5.3-flash"}
			ctx := deadline(t)
			var cancel context.CancelFunc
			if kind == "cancel" {
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			result, err := fixtureRunner(t, p, 1).Run(ctx, req, nil)
			if kind == "provider" {
				if !errors.Is(err, ErrProviderFailed) || len(result.RetryModels) != 1 {
					t.Fatalf("provider failure lacks suggestions: %+v %v", result, err)
				}
			} else if len(result.RetryModels) != 0 {
				t.Fatalf("non-provider outcome suggests provider retry: %+v %v", result, err)
			}
		})
	}
}

func TestQuotaSuggestionsExcludeExhaustedProvider(t *testing.T) {
	p := fixture(t, func(context.Context, *ai.Model, *ai.Context, ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		return nil, &ai.ClaudeAgentUsageLimitError{Message: "fixture quota", ResetsAt: time.Now().Add(time.Hour)}
	})
	req := fixtureRequest(t)
	req.Agent.AlternativeModels = []string{"probe/other", "zai/glm-5.3-flash"}
	runner := fixtureRunner(t, p, 1)
	originalOptions := runner.options
	runner.options = func(ctx context.Context, cwd string) (sdk.RuntimeOptions, error) {
		opts, err := originalOptions(ctx, cwd)
		if err != nil {
			return opts, err
		}
		err = opts.ModelRegistry.SetCustomModels("probe", []string{"worker", "other"})
		return opts, err
	}
	result, err := runner.Run(deadline(t), req, nil)
	if !errors.Is(err, ErrQuotaLimited) || !slices.Equal(result.RetryModels, []string{"zai/glm-5.3-flash"}) {
		t.Fatalf("suggested exhausted provider: %+v %v", result, err)
	}
}
