package subagent

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/losinggeneration/tau/agent/plugins"
	"github.com/losinggeneration/tau/agent/plugins/proto"
	"github.com/losinggeneration/tau/ai"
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
	if err != nil || len(regs.Tools) != 2 || regs.Tools[0].Name != "subagent" {
		t.Fatalf("registrations: %v %v", regs, err)
	}
	args, err := json.Marshal(map[string]string{"agent": "researcher", "task": "inspect source", "cwd": t.TempDir()})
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
	for _, arguments := range []string{`{"agent":"../researcher"}`, `{"agent":"researcher","task":"x","cwd":"relative"}`, `{"agent":"researcher","task":"x","extra":true}`, string(args) + ` {}`} {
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
	args, err := json.Marshal(map[string]string{"agent": "worker", "task": "read", "cwd": cwd})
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
	args, err := json.Marshal(map[string]any{"agent": "worker", "task": "work", "cwd": t.TempDir(), "background": true})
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
	s := testServer(t, runner, t.TempDir(), nil)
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
	parentRuntime, err := sdk.NewRuntime(sdk.RuntimeOptions{Settings: &ai.Settings{}, ModelRegistry: ai.NewModelRegistry(), CredentialStore: credentialStore(t), PluginManager: manager, NoTools: true, NoContextFiles: true, Telemetry: new(false), SessionsDir: t.TempDir()})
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
	run, err := s.runs.Launch(ctx, old.ID(), fixtureRequest(t))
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
