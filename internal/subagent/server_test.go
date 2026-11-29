package subagent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/losinggeneration/tau/agent"
	"github.com/losinggeneration/tau/agent/plugins"
	"github.com/losinggeneration/tau/agent/plugins/proto"
	"github.com/losinggeneration/tau/ai"
	"github.com/losinggeneration/tau/paths"
	"github.com/losinggeneration/tau/sdk"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

func TestForegroundPluginRPC(t *testing.T) {
	ctx := deadline(t)
	p := fixture(t, func(_ context.Context, _ *ai.Model, prompt *ai.Context, _ ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		if !strings.Contains(ai.CurrentSystemPrompt(prompt.Messages), "Read carefully.") {
			t.Error("agent prompt missing")
		}
		return textMessage("delegated result"), nil
	})
	runner := fixtureRunner(t, p, 2)
	dir := t.TempDir()
	definition := strings.Replace(validAgent, "model: probe/researcher", "model: probe/worker", 1)
	if err := os.WriteFile(filepath.Join(dir, "researcher.md"), []byte(definition), 0o600); err != nil {
		t.Fatal(err)
	}
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	proto.RegisterPluginServer(server, testServer(t, runner, dir, nil))
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
		if err := listener.Close(); err != nil {
			t.Error(err)
		}
	})
	conn, err := grpc.NewClient("passthrough:///plugin", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})
	client := proto.NewPluginClient(conn)
	init, err := client.Initialize(ctx, &proto.InitRequest{SessionId: "parent"})
	if err != nil || init.ApiVersion != "1" {
		t.Fatalf("handshake: %v %v", init, err)
	}
	regs, err := client.ListRegistrations(ctx, &proto.ListRegistrationsRequest{})
	if err != nil || len(regs.Tools) != 3 || regs.Tools[0].Name != "subagent" {
		t.Fatalf("registrations: %v %v", regs, err)
	}
	args, err := json.Marshal(map[string]any{"agent": "researcher", "task": "inspect source", "cwd": t.TempDir(), "foreground": true})
	if err != nil {
		t.Fatal(err)
	}
	result, err := client.ExecuteTool(ctx, &proto.ToolCall{ToolName: "subagent", SessionId: "parent", ToolCallId: "call", Arguments: string(args)})
	if err != nil || result.IsError || result.Output != "delegated result" {
		t.Fatalf("tool result: %v %v", result, err)
	}
	if strings.Contains(result.StructuredContent, "usage") {
		t.Fatal("invented usage")
	}
	for _, arguments := range []string{`{"agent":"../researcher"}`, `{"agent":"researcher","task":"x","cwd":"relative"}`, `{"agent":"researcher","task":"x","background":true}`, `{"agent":"researcher","task":"x","extra":true}`, string(args) + ` {}`} {
		result, err := client.ExecuteTool(ctx, &proto.ToolCall{ToolName: "subagent", SessionId: "parent", Arguments: arguments})
		if err != nil || !result.IsError {
			t.Fatalf("invalid arguments accepted: %s %v %v", arguments, result, err)
		}
	}
	shutdown, err := client.Shutdown(ctx, &proto.ShutdownRequest{})
	if err != nil || !shutdown.Graceful {
		t.Fatalf("shutdown: %v %v", shutdown, err)
	}
	result, err = client.ExecuteTool(ctx, &proto.ToolCall{ToolName: "subagent", SessionId: "parent", Arguments: string(args)})
	if err != nil || !result.IsError {
		t.Fatal("launch accepted after shutdown")
	}
}

func TestServerProgress(t *testing.T) {
	ctx := deadline(t)
	delivered := make(chan struct{})
	p := fixture(t, func(ctx context.Context, _ *ai.Model, prompt *ai.Context, _ ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		for _, message := range prompt.Messages {
			if message.ToolCallID != "" {
				select {
				case <-delivered:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				return textMessage("done"), nil
			}
		}
		return toolMessage("read", "file"), nil
	})
	r := fixtureRunner(t, p, 1)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "worker.md"), []byte("---\nmodel: probe/worker\ntools: [read]\n---\nRead a file."), 0o600); err != nil {
		t.Fatal(err)
	}
	cwd := t.TempDir()
	if err := os.WriteFile(filepath.Join(cwd, "file"), []byte("data"), 0o600); err != nil {
		t.Fatal(err)
	}
	args, err := json.Marshal(map[string]any{"agent": "worker", "task": "read", "cwd": cwd, "foreground": true})
	if err != nil {
		t.Fatal(err)
	}
	var callID string
	s := testServer(t, r, dir, func(ctx context.Context, id, line string) error {
		callID = id
		close(delivered)
		if len(line) > maxProgressBytes {
			t.Error("unbounded progress")
		}
		return nil
	})
	result, err := s.ExecuteTool(ctx, &proto.ToolCall{ToolName: "subagent", SessionId: "parent", ToolCallId: "progress-call", Arguments: string(args)})
	if err != nil || result.IsError {
		t.Fatalf("execution: %v %v", result, err)
	}
	if callID != "progress-call" {
		t.Fatalf("progress routed to %q", callID)
	}
	shutdownCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if _, err := s.Shutdown(shutdownCtx, &proto.ShutdownRequest{}); err != nil {
		t.Fatal(err)
	}
}

func testServer(t *testing.T, r *Runner, dir string, progress func(context.Context, string, string) error) *Server {
	t.Helper()
	runs, err := NewRuns(r, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := runs.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	return NewServer(runs, dir, progress)
}

func TestBackgroundToolLifecycle(t *testing.T) {
	ctx := deadline(t)
	started := make(chan struct{}, 2)
	p := fixture(t, func(ctx context.Context, _ *ai.Model, _ *ai.Context, _ ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		started <- struct{}{}
		<-ctx.Done()
		return nil, ctx.Err()
	})
	runner := fixtureRunner(t, p, 1)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "worker.md"), []byte("---\nmodel: probe/worker\ntools: [read]\n---\nWork."), 0o600); err != nil {
		t.Fatal(err)
	}
	s := testServer(t, runner, dir, nil)
	if _, err := s.OnEvent(ctx, &proto.Event{Name: "session_start", SessionId: "parent"}); err != nil {
		t.Fatal(err)
	}
	args, err := json.Marshal(map[string]any{"agent": "worker", "task": "work", "cwd": t.TempDir(), "foreground": false})
	if err != nil {
		t.Fatal(err)
	}
	launch, cancel := context.WithCancel(ctx)
	response, err := s.ExecuteTool(launch, &proto.ToolCall{ToolName: "subagent", SessionId: "parent", Arguments: string(args)})
	if err != nil || response.IsError {
		t.Fatalf("launch: %v %v", response, err)
	}
	cancel()
	var run Run
	if err := json.Unmarshal([]byte(response.StructuredContent), &run); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("background didn't start")
	}
	statusArgs := fmt.Sprintf(`{"id":%q,"action":"status"}`, run.ID)
	response, err = s.ExecuteTool(ctx, &proto.ToolCall{ToolName: "subagent_run", SessionId: "parent", Arguments: statusArgs})
	if err != nil || response.IsError || !strings.Contains(response.Output, "running") {
		t.Fatalf("status: %v %v", response, err)
	}
	response, err = s.ExecuteTool(ctx, &proto.ToolCall{ToolName: "subagent_run", SessionId: "other", Arguments: statusArgs})
	if err != nil || !response.IsError {
		t.Fatal("lookup crossed parent ownership")
	}
	if _, err := s.OnEvent(ctx, &proto.Event{Name: "session_start", SessionId: "replacement"}); err != nil {
		t.Fatal(err)
	}
	if got := waitRun(t, s.runs, "parent", run.ID); got.State != "cancelled" {
		t.Fatalf("switch didn't cancel: %+v", got)
	}
	response, err = s.ExecuteTool(ctx, &proto.ToolCall{ToolName: "subagent_run", SessionId: "parent", Arguments: fmt.Sprintf(`{"id":%q,"action":"result"}`, run.ID)})
	if err != nil || !response.IsError || !strings.Contains(response.StructuredContent, "cancelled") {
		t.Fatalf("cancelled result: %v %v", response, err)
	}
}

// This uses the actual SDK session lifecycle and native plugin manager, not
// synthetic session events, including replacement construction before old close.
func TestSDKParentSwitchCancelsBackground(t *testing.T) {
	ctx := deadline(t)
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	started := make(chan struct{})
	p := fixture(t, func(ctx context.Context, _ *ai.Model, _ *ai.Context, _ ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	runner := fixtureRunner(t, p, 1)
	agentsDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(agentsDir, "worker.md"), []byte("---\nmodel: probe/worker\ntools: [read]\n---\nWork."), 0o600); err != nil {
		t.Fatal(err)
	}
	s := testServer(t, runner, agentsDir, nil)
	listener := bufconn.Listen(1 << 20)
	grpcServer := grpc.NewServer()
	proto.RegisterPluginServer(grpcServer, s)
	served := make(chan error, 1)
	go func() { served <- grpcServer.Serve(listener) }()
	conn, err := grpc.NewClient("passthrough:///lifecycle", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		grpcServer.Stop()
		if err := <-served; err != nil {
			t.Error(err)
		}
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
		if err := listener.Close(); err != nil {
			t.Error(err)
		}
	})
	manager := plugins.NewManager(t.TempDir(), nil, nil, plugins.WithPluginConnector(func(context.Context, string, *plugins.Manifest, string, string) (proto.PluginClient, func(), error) {
		return proto.NewPluginClient(conn), func() {}, nil
	}))
	pluginPath := filepath.Join(t.TempDir(), "subagent-fixture")
	if err := os.WriteFile(pluginPath, []byte("in-process transport"), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.Load(ctx, pluginPath); err != nil {
		t.Fatal(err)
	}
	parentRuntime, err := sdk.NewRuntime(sdk.RuntimeOptions{Settings: &ai.Settings{}, ModelRegistry: ai.NewModelRegistry(), CredentialStore: credentialStore(t), PluginManager: manager, NoBuiltinTools: true, NoContextFiles: true, Telemetry: new(false), SessionsDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := parentRuntime.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	old, err := parentRuntime.NewSession(ctx, sdk.SessionOptions{CWD: t.TempDir(), NoSession: true, SystemPrompt: "Parent", AppendSystemPrompts: []string{}})
	if err != nil {
		t.Fatal(err)
	}
	tool := old.(sdk.ToolLoadout).DescribeTool("subagent")
	if tool == nil {
		t.Fatal("SDK did not register delegation tool")
	}
	result, err := tool.Execute(agent.ToolContext{Context: ctx, ToolCallID: "background", Args: map[string]any{"agent": "worker", "task": "work", "cwd": t.TempDir(), "foreground": false}})
	if err != nil || result.IsError {
		t.Fatalf("SDK delegation failed: %+v %v", result, err)
	}
	var run Run
	if err := json.Unmarshal(result.StructuredContent, &run); err != nil {
		t.Fatal(err)
	}
	if run.Parent != old.ID() {
		t.Fatalf("SDK lost origin: %+v", run)
	}
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("background didn't start")
	}
	replacement, err := parentRuntime.NewSession(ctx, sdk.SessionOptions{CWD: t.TempDir(), NoSession: true, SystemPrompt: "Replacement", AppendSystemPrompts: []string{}})
	if err != nil {
		t.Fatal(err)
	}
	if err := old.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if got := waitRun(t, s.runs, old.ID(), run.ID); got.State != "cancelled" {
		t.Fatalf("SDK switch left old work running: %+v", got)
	}
	if _, err := s.runs.Lookup(replacement.ID(), run.ID); err == nil {
		t.Fatal("replacement retrieved old output")
	}
	if _, err := s.runs.Launch(ctx, old.ID(), fixtureRequest(t)); err == nil {
		t.Fatal("old parent launch accepted")
	}
}

func TestToolFailuresHaveVisibleOutput(t *testing.T) {
	response, err := runResponse(Run{ID: "failed", State: "failed", Error: "child tool failed"}, true)
	if err != nil {
		t.Fatal(err)
	}
	if !response.IsError || !strings.Contains(response.Output, "child tool failed") {
		t.Fatalf("host-visible failure lost: %+v", response)
	}
}

// Keep real runtime/session construction and event draining; inject only Close
// failures so the test covers propagation through Run, the registry, and RPCs.
func TestCleanupFailureThroughPluginLifecycle(t *testing.T) {
	for _, failCreation := range []bool{false, true} {
		t.Run(fmt.Sprint(failCreation), func(t *testing.T) {
			ctx := deadline(t)
			p := fixture(t, func(context.Context, *ai.Model, *ai.Context, ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
				return textMessage("completed output"), nil
			})
			runner := fixtureRunner(t, p, 1)
			cause := errors.New("injected runtime cleanup failure")
			runner.newRuntime = func(options sdk.RuntimeOptions) (sdk.Runtime, error) {
				runtime, err := sdk.NewRuntime(options)
				if err != nil {
					return nil, err
				}
				return closeFailureRuntime{Runtime: runtime, cause: cause, failCreation: failCreation}, nil
			}
			runs, err := NewRuns(runner, "")
			if err != nil {
				t.Fatal(err)
			}
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "worker.md"), []byte("---\nmodel: probe/worker\ntools: [read]\n---\nWork."), 0o600); err != nil {
				t.Fatal(err)
			}
			server := NewServer(runs, dir, nil)
			args, err := json.Marshal(map[string]any{"agent": "worker", "task": "work", "cwd": t.TempDir(), "foreground": true})
			if err != nil {
				t.Fatal(err)
			}
			response, err := server.ExecuteTool(ctx, &proto.ToolCall{ToolName: "subagent", SessionId: "parent", Arguments: string(args)})
			if err != nil || !response.IsError || !strings.Contains(response.Output, cause.Error()) {
				t.Fatalf("cleanup not visible to parent: %+v %v", response, err)
			}
			if !failCreation && !strings.Contains(response.Output, "injected session cleanup failure") {
				t.Fatalf("session cleanup error lost: %+v", response)
			}
			var run Run
			if err := json.Unmarshal([]byte(response.StructuredContent), &run); err != nil {
				t.Fatal(err)
			}
			if run.State != "failed" {
				t.Fatalf("cleanup reported success: %+v", run)
			}
			shutdown, err := server.Shutdown(ctx, &proto.ShutdownRequest{})
			if err != nil || shutdown.Graceful || !strings.Contains(shutdown.Error, cause.Error()) {
				t.Fatalf("shutdown lost failure: %+v %v", shutdown, err)
			}
			// Fixture cleanup also checks Close: acknowledge the deliberately retained error.
			runner.mu.Lock()
			runner.cleanupErr = nil
			runner.mu.Unlock()
		})
	}
}

type closeFailureRuntime struct {
	sdk.Runtime
	cause        error
	failCreation bool
}

func (r closeFailureRuntime) Close(ctx context.Context) error {
	return errors.Join(r.Runtime.Close(ctx), r.cause)
}

func (r closeFailureRuntime) NewSession(ctx context.Context, options sdk.SessionOptions) (sdk.Session, error) {
	if r.failCreation {
		return nil, errors.New("injected session construction failure")
	}
	session, err := r.Runtime.NewSession(ctx, options)
	if err != nil {
		return nil, err
	}
	return closeFailureSession{Session: session}, nil
}

type closeFailureSession struct{ sdk.Session }

func (s closeFailureSession) Close(ctx context.Context) error {
	return errors.Join(s.Session.Close(ctx), errors.New("injected session cleanup failure"))
}

// Exercise unscoped rejection and SDK-owned dispatch through the executable.
func TestBuiltPluginHostSmoke(t *testing.T) {
	binary := os.Getenv("TAU_SUBAGENT_BINARY")
	if binary == "" {
		t.Skip("set TAU_SUBAGENT_BINARY to the built plugin's absolute path")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	originalConfig := paths.ConfigDir()
	config := t.TempDir()
	liveModel := os.Getenv("TAU_SUBAGENT_LIVE_MODEL")
	if liveModel != "" {
		for _, name := range []string{"auth.json", "models.json"} {
			source := filepath.Join(originalConfig, name)
			if _, err := os.Stat(source); os.IsNotExist(err) {
				continue
			} else if err != nil {
				t.Fatal("cannot inspect live configuration")
			}
			if err := os.Symlink(source, filepath.Join(config, name)); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.MkdirAll(filepath.Join(config, "agents"), 0o700); err != nil {
			t.Fatal(err)
		}
		definition := fmt.Sprintf("---\nmodel: %s\ntools: [read]\n---\nFollow the task. Do not use tools.", liveModel)
		if err := os.WriteFile(filepath.Join(config, "agents", "worker.md"), []byte(definition), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("TAU_CONFIG_DIR", config)
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	manager := plugins.NewManager(config, nil, nil)
	manager.SetSessionIDProvider(func() string { return "parent" })
	manager.AddExtensionPath(filepath.Dir(binary))
	defer func() {
		closeCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if err := manager.Shutdown(closeCtx); err != nil {
			t.Error(err)
		}
	}()
	if _, err := manager.Load(ctx, binary, filepath.Join(filepath.Dir(binary), "tau-package.toml")); err != nil {
		t.Fatal(err)
	}
	call := func() {
		response, err := manager.ExecutePluginToolResult(ctx, "subagent", "host-smoke", `{"agent":"worker","task":"smoke","cwd":"/tmp"}`)
		if err != nil {
			t.Fatal(err)
		}
		if !response.IsError || !strings.Contains(response.Output, "originating session is required") {
			t.Fatalf("expected explicit ownership rejection from pinned host: %+v", response)
		}
	}
	call()
	runtime, err := sdk.NewRuntime(sdk.RuntimeOptions{Settings: &ai.Settings{}, ModelRegistry: ai.NewModelRegistry(), CredentialStore: credentialStore(t), PluginManager: manager, NoBuiltinTools: true, NoContextFiles: true, Telemetry: new(false), SessionsDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := runtime.Close(context.Background()); err != nil {
			t.Error(err)
		}
	}()
	parent, err := runtime.NewSession(ctx, sdk.SessionOptions{NoSession: true, CWD: t.TempDir(), SystemPrompt: "Parent", AppendSystemPrompts: []string{}})
	if err != nil {
		t.Fatal(err)
	}
	delegate := func() {
		result, err := parent.(sdk.ToolLoadout).DescribeTool("subagent").Execute(agent.ToolContext{Context: ctx, ToolCallID: "scoped-smoke", Args: map[string]any{"agent": "worker", "task": "Reply only SUBAGENT_SMOKE_OK.", "cwd": t.TempDir()}})
		if err != nil {
			t.Fatal(err)
		}
		if liveModel != "" {
			if result.IsError || !strings.Contains(result.Content, "SUBAGENT_SMOKE_OK") {
				t.Fatal("scoped live host delegation failed")
			}
			var run Run
			if err := json.Unmarshal(result.StructuredContent, &run); err != nil {
				t.Fatal(err)
			}
			if run.Parent != parent.ID() {
				t.Fatal("host delegation lost origin")
			}
		} else if !result.IsError || strings.Contains(result.Content, "originating session is required") {
			t.Fatal("scoped dispatch did not reach agent loading")
		}
	}
	delegate()
	if err := manager.ReloadNamed(ctx, filepath.Base(binary)); err != nil {
		t.Fatalf("staged executable reload failed: %v", err)
	}
	call()
	if err := parent.(sdk.ToolRegistryReloader).ReloadToolRegistry(ctx); err != nil {
		t.Fatal(err)
	}
	delegate()
	t.Logf("native subprocess load, scoped SDK dispatch, unscoped rejection and staged reload passed; live delegation: %t", liveModel != "")
}

func TestQuotaFailureThroughForegroundAndBackground(t *testing.T) {
	reset := time.Now().Add(time.Hour).Truncate(time.Second)
	p := fixture(t, func(context.Context, *ai.Model, *ai.Context, ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		return nil, &ai.ClaudeAgentUsageLimitError{Message: "fixture limit", ResetsAt: reset}
	})
	runner := fixtureRunner(t, p, 1)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "worker.md"), []byte("---\nmodel: probe/worker\ntools: [read]\n---\nWork."), 0o600); err != nil {
		t.Fatal(err)
	}
	server := testServer(t, runner, dir, nil)
	for _, background := range []bool{false, true} {
		args, err := json.Marshal(map[string]any{"agent": "worker", "task": "work", "cwd": t.TempDir(), "foreground": !background})
		if err != nil {
			t.Fatal(err)
		}
		response, err := server.ExecuteTool(deadline(t), &proto.ToolCall{ToolName: "subagent", SessionId: "parent", Arguments: string(args)})
		if err != nil {
			t.Fatal(err)
		}
		var run Run
		if err := json.Unmarshal([]byte(response.StructuredContent), &run); err != nil {
			t.Fatal(err)
		}
		if background {
			run = waitRun(t, server.runs, "parent", run.ID)
			response, err = server.ExecuteTool(deadline(t), &proto.ToolCall{ToolName: "subagent_run", SessionId: "parent", Arguments: fmt.Sprintf(`{"id":%q,"action":"result"}`, run.ID)})
			if err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal([]byte(response.StructuredContent), &run); err != nil {
				t.Fatal(err)
			}
		}
		if !response.IsError || run.State != "failed" || run.Result.Quota == nil || run.Result.Quota.ResetsAt != reset.UTC().Format(time.RFC3339) || !strings.Contains(response.Output, reset.UTC().Format(time.RFC3339)) {
			t.Fatalf("quota misreported: %+v %+v", response, run)
		}
		snapshot, err := server.runs.Lookup("parent", run.ID)
		if err != nil {
			t.Fatal(err)
		}
		snapshot.Result.Quota.ResetsAt = "changed"
		retained, err := server.runs.Lookup("parent", run.ID)
		if err != nil || retained.Result.Quota.ResetsAt == "changed" {
			t.Fatal("quota snapshot shares mutable state")
		}
	}
}

func TestParallelDelegationSharesLifecycle(t *testing.T) {
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	p := fixture(t, func(ctx context.Context, _ *ai.Model, _ *ai.Context, _ ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		started <- struct{}{}
		select {
		case <-release:
			return textMessage("parallel result"), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	runner := fixtureRunner(t, p, 2)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "worker.md"), []byte("---\nmodel: probe/worker\ntools: [read]\n---\nWork."), 0o600); err != nil {
		t.Fatal(err)
	}
	server := testServer(t, runner, dir, nil)
	task := map[string]string{"agent": "worker", "task": "inspect", "cwd": t.TempDir()}
	args, err := json.Marshal(map[string]any{"tasks": []any{task, task}, "foreground": true})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan *proto.ToolResult, 1)
	go func() {
		response, err := server.ExecuteTool(deadline(t), &proto.ToolCall{ToolName: "subagent_parallel", SessionId: "parent", Arguments: string(args)})
		if err != nil {
			t.Error(err)
		}
		done <- response
	}()
	for range 2 {
		select {
		case <-started:
		case <-deadline(t).Done():
			t.Fatal("parallel tasks didn't overlap")
		}
	}
	close(release)
	response := <-done
	if response == nil || response.IsError {
		t.Fatalf("parallel failed: %v", response)
	}
	var results []struct {
		Run Run `json:"run"`
	}
	if err := json.Unmarshal([]byte(response.Output), &results); err != nil {
		t.Fatal(err)
	}
	if len(results) != 2 || results[0].Run.ID == results[1].Run.ID {
		t.Fatalf("missing independent run IDs: %+v", results)
	}
	for _, result := range results {
		run, err := server.runs.Lookup("parent", result.Run.ID)
		if err != nil || run.State != "succeeded" || run.Result.Output != "parallel result" {
			t.Fatalf("batch bypassed lifecycle: %+v %v", run, err)
		}
	}
	for _, invalid := range []string{`{"tasks":[]}`, `{"tasks":[{"agent":"missing","task":"x","cwd":"/tmp"}]}`, `{"tasks":[{"agent":"worker","task":"x","cwd":"relative"}]}`, `{"tasks":[{"agent":"worker","task":"x","cwd":"/tmp"}],"notify":true,"foreground":true}`, `{"tasks":[{"agent":"worker","task":"x","cwd":"/tmp"}],"background":true}`} {
		response, err := server.ExecuteTool(deadline(t), &proto.ToolCall{ToolName: "subagent_parallel", SessionId: "parent", Arguments: invalid})
		if err != nil || !response.IsError {
			t.Fatalf("invalid batch accepted: %+v %v", response, err)
		}
	}
}

func TestBackgroundParallelReturnsIndependentManagementHandles(t *testing.T) {
	started := make(chan struct{}, 2)
	p := fixture(t, func(ctx context.Context, _ *ai.Model, _ *ai.Context, _ ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		started <- struct{}{}
		<-ctx.Done()
		return nil, ctx.Err()
	})
	server := testServer(t, fixtureRunner(t, p, 2), t.TempDir(), nil)
	if err := os.WriteFile(filepath.Join(server.agentsDir, "worker.md"), []byte("---\nmodel: probe/worker\ntools: [read]\n---\nWork."), 0o600); err != nil {
		t.Fatal(err)
	}
	args, err := json.Marshal(map[string]any{"foreground": false, "tasks": []any{map[string]string{"agent": "worker", "task": "a", "cwd": t.TempDir()}, map[string]string{"agent": "worker", "task": "b", "cwd": t.TempDir()}}})
	if err != nil {
		t.Fatal(err)
	}
	launch, cancel := context.WithCancel(deadline(t))
	response, err := server.ExecuteTool(launch, &proto.ToolCall{ToolName: "subagent_parallel", SessionId: "parent", Arguments: string(args)})
	cancel()
	if err != nil || response.IsError {
		t.Fatalf("batch launch: %+v %v", response, err)
	}
	var batch []struct {
		Run Run `json:"run"`
	}
	if err := json.Unmarshal([]byte(response.Output), &batch); err != nil {
		t.Fatal(err)
	}
	if len(batch) != 2 {
		t.Fatalf("missing handles: %s", response.Output)
	}
	for range 2 {
		select {
		case <-started:
		case <-deadline(t).Done():
			t.Fatal("launch RPC cancellation killed background batch")
		}
	}
	for _, item := range batch {
		if _, err := server.runs.Cancel("other", item.Run.ID); err == nil {
			t.Fatal("wrong owner cancelled batch child")
		}
		if _, err := server.runs.Cancel("parent", item.Run.ID); err != nil {
			t.Fatal(err)
		}
		if run := waitRun(t, server.runs, "parent", item.Run.ID); run.State != "cancelled" {
			t.Fatalf("batch child not cancelled: %+v", run)
		}
	}
}

func TestRegistrationAdvertisesConfiguredAgents(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "researcher.md"), []byte(validAgent), 0o600); err != nil {
		t.Fatal(err)
	}
	server := NewServer(nil, dir, nil)
	regs, err := server.ListRegistrations(t.Context(), &proto.ListRegistrationsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	for _, tool := range regs.Tools {
		if tool.Name == "subagent_run" {
			continue
		}
		var properties map[string]any
		if err := json.Unmarshal([]byte(tool.Parameters["properties"]), &properties); err != nil {
			t.Fatal(err)
		}
		if tool.Name == "subagent_parallel" {
			properties = properties["tasks"].(map[string]any)["items"].(map[string]any)["properties"].(map[string]any)
		}
		model, ok := properties["model"].(map[string]any)
		if !ok || model["type"] != "string" || !strings.Contains(fmt.Sprint(model["description"]), "provider/model") {
			t.Fatalf("model override missing from %s schema: %+v", tool.Name, model)
		}
		field := properties["agent"].(map[string]any)
		choices, _ := field["enum"].([]any)
		if len(choices) != 1 || choices[0] != "researcher" {
			t.Fatalf("%s leaves the model guessing agent names: %+v", tool.Name, field)
		}
		if !strings.Contains(fmt.Sprint(field["description"]), "Read source files") {
			t.Fatalf("agent purpose missing: %+v", field)
		}
	}
	_, err = LoadAgent(dir, "general")
	if err == nil || !strings.Contains(err.Error(), "available agents: researcher") {
		t.Fatalf("unknown-agent error doesn't help recovery: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "reviewer.md"), []byte(strings.ReplaceAll(validAgent, "researcher", "reviewer")), 0o600); err != nil {
		t.Fatal(err)
	}
	regs, err = server.ListRegistrations(t.Context(), &proto.ListRegistrationsRequest{})
	if err != nil || !strings.Contains(regs.Tools[0].Parameters["properties"], "reviewer") {
		t.Fatalf("registration refresh omitted new definition: %v %v", regs, err)
	}
}

func TestRegistrationWithoutAgentDefinitions(t *testing.T) {
	server := NewServer(nil, filepath.Join(t.TempDir(), "missing"), nil)
	regs, err := server.ListRegistrations(t.Context(), &proto.ListRegistrationsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(regs.Tools[0].Parameters["properties"], "No agents configured") {
		t.Fatal("empty catalog implies a default agent")
	}
	if _, err := LoadAgent(server.agentsDir, "general"); err == nil || !strings.Contains(err.Error(), "none configured") {
		t.Fatalf("empty-catalog error: %v", err)
	}
}

func TestPerCallModelOverride(t *testing.T) {
	p := fixture(t, func(_ context.Context, m *ai.Model, prompt *ai.Context, options ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		if m.Provider == "alternate" && options.APIKey != "alternate-key" {
			t.Error("override didn't select alternate credentials")
		}
		if !strings.Contains(ai.CurrentSystemPrompt(prompt.Messages), "Work.") {
			t.Error("override replaced agent prompt")
		}
		for _, tool := range prompt.Tools {
			if tool.Name != "read" {
				t.Error("override broadened tools")
			}
		}
		return textMessage(m.Provider + "/" + m.ID), nil
	})
	path := filepath.Join(t.TempDir(), "models.json")
	data, err := json.Marshal(ai.ModelRegistryFile{Providers: map[string]ai.ModelRegistryProvider{
		"probe":     {API: p.api, Models: []ai.ModelRegistryModel{{ID: "worker", ContextWindow: 128000}}},
		"alternate": {API: p.api, Models: []ai.ModelRegistryModel{{ID: "replacement", ContextWindow: 128000}}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	credentials := credentialStore(t)
	if err := credentials.Set(t.Context(), "alternate", ai.NewAPIKeyCredential("alternate-key")); err != nil {
		t.Fatal(err)
	}
	runner, err := NewRunner(func(context.Context, string) (sdk.RuntimeOptions, error) {
		registry, err := ai.LoadModelRegistry(path)
		return sdk.RuntimeOptions{Settings: &ai.Settings{}, ModelRegistry: registry, CredentialStore: credentials, IgnoreEnv: true, Compaction: &sdk.CompactionSettings{Disabled: true}}, err
	}, 2)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "worker.md"), []byte("---\nmodel: probe/worker\ntools: [read]\n---\nWork."), 0o600); err != nil {
		t.Fatal(err)
	}
	server := testServer(t, runner, dir, nil)
	for _, parallel := range []bool{false, true} {
		for _, background := range []bool{false, true} {
			task := map[string]any{"agent": "worker", "task": "identify model", "cwd": t.TempDir(), "model": "alternate/replacement"}
			args := task
			tool := "subagent"
			if parallel {
				args = map[string]any{"tasks": []any{task}, "foreground": !background}
				tool = "subagent_parallel"
			} else {
				args["foreground"] = !background
			}
			encoded, err := json.Marshal(args)
			if err != nil {
				t.Fatal(err)
			}
			response, err := server.ExecuteTool(deadline(t), &proto.ToolCall{ToolName: tool, SessionId: "parent", Arguments: string(encoded)})
			if err != nil || response.IsError {
				t.Fatalf("override parallel=%t background=%t: %+v %v", parallel, background, response, err)
			}
			var run Run
			if parallel {
				var items []struct {
					Run Run `json:"run"`
				}
				if err := json.Unmarshal([]byte(response.StructuredContent), &items); err != nil {
					t.Fatal(err)
				}
				run = items[0].Run
			} else {
				if err := json.Unmarshal([]byte(response.StructuredContent), &run); err != nil {
					t.Fatal(err)
				}
			}
			run = waitRun(t, server.runs, "parent", run.ID)
			if run.State != "succeeded" || run.Result.Output != "alternate/replacement" {
				t.Fatalf("override didn't reach SDK: %+v", run)
			}
		}
	}
	args, err := json.Marshal(map[string]any{"agent": "worker", "task": "default", "cwd": t.TempDir(), "foreground": true})
	if err != nil {
		t.Fatal(err)
	}
	response, err := server.ExecuteTool(deadline(t), &proto.ToolCall{ToolName: "subagent", SessionId: "parent", Arguments: string(args)})
	if err != nil || response.IsError || response.Output != "probe/worker" {
		t.Fatalf("override changed agent default: %+v %v", response, err)
	}
}

func TestInvalidPerCallModelOverride(t *testing.T) {
	p := fixture(t, func(context.Context, *ai.Model, *ai.Context, ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		t.Error("invalid override called provider")
		return textMessage("unexpected"), nil
	})
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "worker.md"), []byte("---\nmodel: probe/worker\ntools: [read]\n---\nWork."), 0o600); err != nil {
		t.Fatal(err)
	}
	server := testServer(t, fixtureRunner(t, p, 2), dir, nil)
	for _, parallel := range []bool{false, true} {
		for _, model := range []any{"", "worker", "/worker", "probe/", "probe/worker\n", "probe/worker other", 42} {
			task := map[string]any{"agent": "worker", "task": "work", "cwd": t.TempDir(), "model": model}
			args := task
			tool := "subagent"
			if parallel {
				args = map[string]any{"tasks": []any{task}}
				tool = "subagent_parallel"
			}
			encoded, err := json.Marshal(args)
			if err != nil {
				t.Fatal(err)
			}
			response, err := server.ExecuteTool(deadline(t), &proto.ToolCall{ToolName: tool, SessionId: "parent", Arguments: string(encoded)})
			if err != nil || !response.IsError {
				t.Fatalf("invalid model accepted: %v %+v %v", model, response, err)
			}
		}
	}
	args, err := json.Marshal(map[string]any{"agent": "worker", "task": "work", "cwd": t.TempDir(), "model": "probe/does-not-exist", "foreground": true})
	if err != nil {
		t.Fatal(err)
	}
	response, err := server.ExecuteTool(deadline(t), &proto.ToolCall{ToolName: "subagent", SessionId: "parent", Arguments: string(args)})
	if err != nil || !response.IsError {
		t.Fatalf("unknown model silently fell back: %+v %v", response, err)
	}
}

func TestRetrySuggestionsReachForegroundAndBackgroundResults(t *testing.T) {
	for _, background := range []bool{false, true} {
		t.Run(fmt.Sprint(background), func(t *testing.T) {
			p := fixture(t, func(context.Context, *ai.Model, *ai.Context, ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
				return nil, &ai.ClaudeAgentUsageLimitError{Message: "fixture quota", ResetsAt: time.Now().Add(time.Hour)}
			})
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "worker.md"), []byte("---\nmodel: probe/worker\nalternative_models: [zai/glm-5.3-flash, minimax/MiniMax-M3.1-Flash]\ntools: [read]\n---\nWork."), 0o600); err != nil {
				t.Fatal(err)
			}
			server := testServer(t, fixtureRunner(t, p, 1), dir, nil)
			args, err := json.Marshal(map[string]any{"agent": "worker", "task": "work", "cwd": t.TempDir(), "foreground": !background})
			if err != nil {
				t.Fatal(err)
			}
			response, err := server.ExecuteTool(deadline(t), &proto.ToolCall{ToolName: "subagent", SessionId: "parent", Arguments: string(args)})
			if err != nil {
				t.Fatal(err)
			}
			var run Run
			if err := json.Unmarshal([]byte(response.StructuredContent), &run); err != nil {
				t.Fatal(err)
			}
			if background {
				waitRun(t, server.runs, "parent", run.ID)
				response, err = server.ExecuteTool(deadline(t), &proto.ToolCall{ToolName: "subagent_run", SessionId: "parent", Arguments: fmt.Sprintf(`{"id":%q,"action":"result"}`, run.ID)})
				if err != nil {
					t.Fatal(err)
				}
				if err := json.Unmarshal([]byte(response.StructuredContent), &run); err != nil {
					t.Fatal(err)
				}
			}
			if !response.IsError || len(run.Result.RetryModels) != 2 || !strings.Contains(response.Output, "zai/glm-5.3-flash") || !strings.Contains(response.Output, "unverified") {
				t.Fatalf("suggestions invisible: %+v", response)
			}
			snapshot, err := server.runs.Lookup("parent", run.ID)
			if err != nil {
				t.Fatal(err)
			}
			snapshot.Result.RetryModels[0] = "mutated"
			retained, err := server.runs.Lookup("parent", run.ID)
			if err != nil || retained.Result.RetryModels[0] == "mutated" {
				t.Fatal("retry model snapshot shares mutable state")
			}
		})
	}
}

func TestModelOverrideRetainsDefaultAsRetryCandidate(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "worker.md"), []byte("---\nmodel: zai/glm-5.3-flash\nalternative_models: [minimax/MiniMax-M3.1-Flash]\ntools: [read]\n---\nWork."), 0o600); err != nil {
		t.Fatal(err)
	}
	server := NewServer(nil, dir, nil)
	regs, err := server.ListRegistrations(t.Context(), &proto.ListRegistrationsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	for _, tool := range regs.Tools {
		if tool.Name == "subagent_run" {
			continue
		}
		if !strings.Contains(tool.Parameters["properties"], "zai/glm-5.3-flash") || !strings.Contains(tool.Parameters["properties"], "minimax/MiniMax-M3.1-Flash") {
			t.Fatalf("model shortlist hidden from %s", tool.Name)
		}
	}
	agent, err := server.agentForCall("worker", new("minimax/MiniMax-M3.1-Flash"))
	if err != nil || len(agent.AlternativeModels) != 2 || agent.AlternativeModels[0] != "zai/glm-5.3-flash" {
		t.Fatalf("lost original default: %+v %v", agent, err)
	}
	original, err := LoadAgent(dir, "worker")
	if err != nil || original.Model != "zai/glm-5.3-flash" || len(original.AlternativeModels) != 1 {
		t.Fatalf("override rewrote definition: %+v %v", original, err)
	}
}

func TestDelegationDefaultsToBackgroundAndAdvertisesForeground(t *testing.T) {
	for _, parallel := range []bool{false, true} {
		for _, notify := range []bool{false, true} {
			t.Run(fmt.Sprintf("parallel=%t/notify=%t", parallel, notify), func(t *testing.T) {
				started := make(chan struct{})
				p := fixture(t, func(ctx context.Context, _ *ai.Model, _ *ai.Context, _ ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
					close(started)
					<-ctx.Done()
					return nil, ctx.Err()
				})
				dir := t.TempDir()
				if err := os.WriteFile(filepath.Join(dir, "worker.md"), []byte("---\nmodel: probe/worker\ntools: [read]\n---\nWork."), 0o600); err != nil {
					t.Fatal(err)
				}
				server := testServer(t, fixtureRunner(t, p, 1), dir, nil)
				regs, err := server.ListRegistrations(t.Context(), &proto.ListRegistrationsRequest{})
				if err != nil {
					t.Fatal(err)
				}
				tool := "subagent"
				args := map[string]any{"agent": "worker", "task": "work", "cwd": t.TempDir()}
				if parallel {
					tool = "subagent_parallel"
					args = map[string]any{"tasks": []any{args}}
				}
				for _, reg := range regs.Tools {
					if reg.Name == tool {
						var props map[string]map[string]any
						if err := json.Unmarshal([]byte(reg.Parameters["properties"]), &props); err != nil {
							t.Fatal(err)
						}
						if props["foreground"]["default"] != false || props["background"] != nil {
							t.Fatalf("wrong mode schema: %s", reg.Parameters["properties"])
						}
						description := fmt.Sprint(props["notify"]["description"])
						if strings.Contains(reg.Description+description, "end your turn") || strings.Contains(description, "follow-up") {
							t.Fatalf("stale follow-up guidance: %s %s", reg.Description, description)
						}
						for _, guidance := range []string{"steering", "next agent-loop boundary", "poll", "sleep"} {
							if !strings.Contains(description, guidance) {
								t.Fatalf("notification guidance missing %q: %s", guidance, description)
							}
						}
					}
				}
				if notify {
					args["notify"] = true
				}
				data, err := json.Marshal(args)
				if err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithCancel(deadline(t))
				defer cancel()
				response, err := server.ExecuteTool(ctx, &proto.ToolCall{ToolName: tool, SessionId: "parent", Arguments: string(data)})
				if err != nil || response.IsError {
					t.Fatalf("default launch: %v %v", response, err)
				}
				cancel()
				select {
				case <-started:
				case <-deadline(t).Done():
					t.Fatal("default background didn't start")
				}
				if !strings.Contains(response.Output, `"id":`) {
					t.Fatal("launch didn't return handle")
				}
				args["notify"] = true
				args["foreground"] = true
				data, err = json.Marshal(args)
				if err != nil {
					t.Fatal(err)
				}
				response, err = server.ExecuteTool(deadline(t), &proto.ToolCall{ToolName: tool, SessionId: "parent", Arguments: string(data)})
				if err != nil || !response.IsError || !strings.Contains(response.Output, "notify conflicts with foreground:true") {
					t.Fatalf("foreground notify accepted: %v %v", response, err)
				}
			})
		}
	}
}
