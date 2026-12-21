package subagent

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/losinggeneration/tau/ai"
)

func TestStatusReportsRunningQueuedAndClears(t *testing.T) {
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	p := fixture(t, func(ctx context.Context, _ *ai.Model, _ *ai.Context, _ ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		started <- struct{}{}
		select {
		case <-release:
			return textMessage("done"), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	runs := testRuns(t, fixtureRunner(t, p, 1), "")
	messages := make(chan string, 32)
	ctx, cancel := context.WithCancel(deadline(t))
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- runs.ReportStatus(ctx, func(_ context.Context, message string) error { messages <- message; return nil })
	}()
	waitStatus := func(want string) {
		t.Helper()
		for {
			select {
			case got := <-messages:
				if got == want {
					return
				}
			case <-ctx.Done():
				t.Fatalf("missing status %q", want)
			}
		}
	}
	waitStatus("")
	req := fixtureRequest(t)
	foreground := make(chan error, 1)
	go func() { _, err := runs.Foreground(ctx, "parent", req, nil); foreground <- err }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("foreground didn't start")
	}
	waitStatus("Subagents: 1 running · 0 queued")
	run, err := runs.Launch(ctx, "parent", req)
	if err != nil {
		t.Fatal(err)
	}
	waitStatus("Subagents: 1 running · 1 queued")
	if _, err := runs.Cancel("parent", run.ID); err != nil {
		t.Fatal(err)
	}
	waitStatus("Subagents: 1 running · 0 queued")
	close(release)
	if err := <-foreground; err != nil {
		t.Fatal(err)
	}
	waitStatus("")
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestSlowStatusDeliveryDoesNotBlockRunsOrShutdown(t *testing.T) {
	started := make(chan struct{})
	p := fixture(t, func(ctx context.Context, _ *ai.Model, _ *ai.Context, _ ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	runs := testRuns(t, fixtureRunner(t, p, 1), "")
	if _, err := runs.Launch(deadline(t), "parent", fixtureRequest(t)); err != nil {
		t.Fatal(err)
	}
	<-started
	ctx, cancel := context.WithCancel(deadline(t))
	defer cancel()
	entered := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- runs.ReportStatus(ctx, func(ctx context.Context, message string) error {
			if message == "" {
				return nil
			}
			close(entered)
			<-ctx.Done()
			return ctx.Err()
		})
	}()
	<-entered
	if err := runs.Close(deadline(t)); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := <-done; err != nil && !strings.Contains(err.Error(), "context") {
		t.Fatal(err)
	}
}

func TestStatusClearsOnReporterStop(t *testing.T) {
	p := fixture(t, func(ctx context.Context, _ *ai.Model, _ *ai.Context, _ ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	runs := testRuns(t, fixtureRunner(t, p, 1), "")
	if _, err := runs.Launch(deadline(t), "parent", fixtureRequest(t)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(deadline(t))
	defer cancel()
	messages := make(chan string, 32)
	done := make(chan error, 1)
	go func() {
		done <- runs.ReportStatus(ctx, func(_ context.Context, message string) error { messages <- message; return nil })
	}()
	select {
	case message := <-messages:
		if message == "" {
			t.Fatal("active work not reported")
		}
	case <-time.After(time.Second):
		t.Fatal("no initial status")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	select {
	case message := <-messages:
		if message != "" {
			t.Fatalf("status wasn't cleared: %q", message)
		}
	default:
		t.Fatal("reporter didn't clear status")
	}
}

func TestStatusRetriesDeliveryAndObservesParentSwitch(t *testing.T) {
	started := make(chan struct{})
	p := fixture(t, func(ctx context.Context, _ *ai.Model, _ *ai.Context, _ ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	runs := testRuns(t, fixtureRunner(t, p, 1), "")
	if _, err := runs.Launch(deadline(t), "origin", fixtureRequest(t)); err != nil {
		t.Fatal(err)
	}
	<-started
	ctx, cancel := context.WithCancel(deadline(t))
	defer cancel()
	messages := make(chan string, 8)
	done := make(chan error, 1)
	go func() {
		calls := 0
		done <- runs.ReportStatus(ctx, func(_ context.Context, message string) error {
			calls++
			if calls == 1 {
				return errors.New("status unavailable")
			}
			messages <- message
			return nil
		})
	}()
	select {
	case message := <-messages:
		if message != "Subagents: 1 running · 0 queued" {
			t.Fatal(message)
		}
	case <-ctx.Done():
		t.Fatal("status wasn't retried")
	}
	runs.ParentEvent("session_start", "replacement")
	select {
	case message := <-messages:
		if message != "" {
			t.Fatalf("cancelled run left status: %s", message)
		}
	case <-ctx.Done():
		t.Fatal("switch didn't clear status")
	}
	cancel()
	if err := <-done; err == nil || !strings.Contains(err.Error(), "status unavailable") {
		t.Fatalf("delivery error was lost: %v", err)
	}
}

func TestPendingTurnLastsUntilCompletionIsDelivered(t *testing.T) {
	release := make(chan struct{})
	p := fixture(t, func(ctx context.Context, _ *ai.Model, _ *ai.Context, _ ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		select {
		case <-release:
			return textMessage("done"), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	runs := testRuns(t, fixtureRunner(t, p, 2), "")
	delivering, delivered := make(chan struct{}), make(chan struct{})
	runs.SetCompletionSender(func(ctx context.Context, _ Run) error {
		close(delivering)
		select {
		case <-delivered:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	ctx := deadline(t)
	want := func(reason string) {
		t.Helper()
		if got := runs.pendingTurn(); got != (report{session: "parent", message: reason}) {
			t.Fatalf("pending turn = %+v, want %q", got, reason)
		}
	}
	req := fixtureRequest(t)
	if _, err := runs.Launch(ctx, "parent", req); err != nil {
		t.Fatal(err)
	}
	want("") // Nothing resumes the parent without notify.
	req.Notify = true
	if _, err := runs.Launch(ctx, "parent", req); err != nil {
		t.Fatal(err)
	}
	want("1 subagent")
	cancelled, err := runs.Launch(ctx, "parent", req)
	if err != nil {
		t.Fatal(err)
	}
	want("2 subagents")
	if _, err := runs.Cancel("parent", cancelled.ID); err != nil {
		t.Fatal(err)
	}
	want("1 subagent")
	close(release)
	select {
	case <-delivering:
	case <-ctx.Done():
		t.Fatal("completion wasn't sent")
	}
	want("1 subagent")
	close(delivered)
	for runs.pendingTurn().message != "" {
		select {
		case <-ctx.Done():
			t.Fatal("pending turn outlived delivery")
		case <-time.After(time.Millisecond):
		}
	}
}

func TestPendingTurnClearsPreviousParent(t *testing.T) {
	p := fixture(t, func(ctx context.Context, _ *ai.Model, _ *ai.Context, _ ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	runs := testRuns(t, fixtureRunner(t, p, 1), "")
	req := fixtureRequest(t)
	req.Notify = true
	if _, err := runs.Launch(deadline(t), "origin", req); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(deadline(t))
	defer cancel()
	sent := make(chan report, 8)
	done := make(chan error, 1)
	go func() {
		done <- runs.ReportPendingTurn(ctx, func(_ context.Context, session, reason string) error {
			sent <- report{session: session, message: reason}
			return nil
		})
	}()
	want := func(value report) {
		t.Helper()
		select {
		case got := <-sent:
			if got != value {
				t.Fatalf("sent %+v, want %+v", got, value)
			}
		case <-ctx.Done():
			t.Fatalf("missing %+v", value)
		}
	}
	want(report{session: "origin", message: "1 subagent"})
	runs.ParentEvent("session_start", "replacement")
	want(report{session: "origin"})
	want(report{session: "replacement"})
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
