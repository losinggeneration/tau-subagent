package subagent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/losinggeneration/tau/ai"
)

func testRuns(t *testing.T, runner *Runner, path string) *Runs {
	t.Helper()
	r, err := NewRuns(runner, path)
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

func waitRun(t *testing.T, r *Runs, parent, id string) Run {
	t.Helper()
	ctx := deadline(t)
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		run, err := r.Lookup(parent, id)
		if err != nil {
			t.Fatal(err)
		}
		if terminal(run.State) {
			return run
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatal("run did not settle")
		}
	}
}

func TestBackgroundOutlivesLaunchRPC(t *testing.T) {
	ctx := deadline(t)
	started, release := make(chan struct{}), make(chan struct{})
	p := fixture(t, func(ctx context.Context, _ *ai.Model, _ *ai.Context, _ ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		close(started)
		select {
		case <-release:
			return textMessage("background result"), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	r := testRuns(t, fixtureRunner(t, p, 1), "")
	launch, cancel := context.WithCancel(ctx)
	run, err := r.Launch(launch, "parent", fixtureRequest(t))
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("background run didn't start")
	}
	status, err := r.Lookup("parent", run.ID)
	if err != nil || status.State != "running" {
		t.Fatalf("background didn't survive launch: %+v %v", status, err)
	}
	close(release)
	result := waitRun(t, r, "parent", run.ID)
	if result.State != "succeeded" || result.Result.Output != "background result" {
		t.Fatalf("wrong result: %+v", result)
	}
	if _, err := r.Lookup("replacement", run.ID); err == nil {
		t.Fatal("result entered another parent")
	}
	if _, err := r.Cancel("replacement", run.ID); err == nil {
		t.Fatal("other parent cancelled run")
	}
}

func TestSharedConcurrencyAndQueuedCancellation(t *testing.T) {
	ctx := deadline(t)
	started := make(chan struct{}, 3)
	release := make(chan struct{})
	var calls atomic.Int32
	p := fixture(t, func(ctx context.Context, _ *ai.Model, _ *ai.Context, _ ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		calls.Add(1)
		started <- struct{}{}
		select {
		case <-release:
			return textMessage("done"), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	r := testRuns(t, fixtureRunner(t, p, 1), "")
	req := fixtureRequest(t)
	first, err := r.Launch(ctx, "parent", req)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("first didn't start")
	}
	queued, err := r.Launch(ctx, "parent", req)
	if err != nil {
		t.Fatal(err)
	}
	cancelled, err := r.Cancel("parent", queued.ID)
	if err != nil {
		t.Fatal(err)
	}
	if cancelled.State != "cancelled" && cancelled.State != "queued" {
		t.Fatalf("unexpected queued cancellation: %+v", cancelled)
	}
	foreground := make(chan Run, 1)
	go func() {
		run, err := r.Foreground(ctx, "parent", req, nil)
		if err != nil {
			t.Error(err)
		}
		foreground <- run
	}()
	// Neither queued request can enter provider work until the first releases.
	select {
	case <-started:
		t.Fatal("foreground bypassed concurrency limit")
	case <-time.After(10 * time.Millisecond):
	}
	close(release)
	select {
	case run := <-foreground:
		if run.State != "succeeded" {
			t.Fatalf("foreground failed: %+v", run)
		}
	case <-ctx.Done():
		t.Fatal("foreground didn't finish")
	}
	if got := waitRun(t, r, "parent", queued.ID); got.State != "cancelled" {
		t.Fatalf("queued cancellation: %+v", got)
	}
	if got := waitRun(t, r, "parent", first.ID); got.State != "succeeded" {
		t.Fatalf("first failed: %+v", got)
	}
	if calls.Load() != 2 {
		t.Fatalf("cancelled queued work reached provider: %d", calls.Load())
	}
}

func TestParentLifecycleOrders(t *testing.T) {
	for _, order := range []string{"start-before-shutdown", "shutdown-before-start", "shutdown-only"} {
		t.Run(order, func(t *testing.T) {
			ctx := deadline(t)
			started := make(chan struct{}, 2)
			p := fixture(t, func(ctx context.Context, _ *ai.Model, _ *ai.Context, _ ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
				started <- struct{}{}
				<-ctx.Done()
				return nil, ctx.Err()
			})
			r := testRuns(t, fixtureRunner(t, p, 1), "")
			req := fixtureRequest(t)
			r.ParentEvent("session_start", "old")
			run, err := r.Launch(ctx, "old", req)
			if err != nil {
				t.Fatal(err)
			}
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal("run didn't start")
			}
			if order == "start-before-shutdown" {
				r.ParentEvent("session_start", "new")
				r.ParentEvent("session_shutdown", "old")
			} else {
				r.ParentEvent("session_shutdown", "old")
				if order != "shutdown-only" {
					r.ParentEvent("session_start", "new")
				}
			}
			if got := waitRun(t, r, "old", run.ID); got.State != "cancelled" {
				t.Fatalf("old run survived: %+v", got)
			}
			if _, err := r.Launch(ctx, "old", req); err == nil {
				t.Fatal("stale launch admitted")
			}
			if order != "shutdown-only" {
				newRun, err := r.Launch(ctx, "new", req)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := r.Cancel("new", newRun.ID); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestRestartMetadata(t *testing.T) {
	ctx := deadline(t)
	path := filepath.Join(t.TempDir(), "runs.json")
	started := make(chan struct{})
	p := fixture(t, func(ctx context.Context, _ *ai.Model, _ *ai.Context, _ ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	r := testRuns(t, fixtureRunner(t, p, 1), path)
	req := fixtureRequest(t)
	req.Task = "secret task text"
	run, err := r.Launch(ctx, "parent", req)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("didn't start")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), req.Task) || strings.Contains(string(data), req.Agent.Prompt) {
		t.Fatal("prompt/task persisted")
	}
	// Copy the running snapshot to model abrupt process termination.
	snapshotPath := filepath.Join(t.TempDir(), "runs.json")
	if err := os.WriteFile(snapshotPath, data, 0o600); err != nil {
		t.Fatal(err)
	}
	restored := testRuns(t, fixtureRunner(t, p, 1), snapshotPath)
	got, err := restored.Lookup("parent", run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != "cancelled" || !got.Interrupted || !got.ResultUnavailable {
		t.Fatalf("restored a phantom worker: %+v", got)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatal("metadata isn't private")
	}
}

func TestRetentionAndLookupRaces(t *testing.T) {
	ctx := deadline(t)
	p := fixture(t, func(context.Context, *ai.Model, *ai.Context, ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		return textMessage("done"), nil
	})
	r := testRuns(t, fixtureRunner(t, p, 2), "")
	req := fixtureRequest(t)
	first, err := r.Foreground(ctx, "parent", req, nil)
	if err != nil {
		t.Fatal(err)
	}
	for range maxRuns {
		if _, err := r.Foreground(ctx, "parent", req, nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := r.Lookup("parent", first.ID); err == nil {
		t.Fatal("retention not bounded")
	}
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() {
			run, err := r.Launch(ctx, "parent", req)
			if err != nil {
				t.Error(err)
				return
			}
			for range 5 {
				if _, err := r.Lookup("parent", run.ID); err != nil {
					t.Error(err)
				}
				if _, err := r.Cancel("parent", run.ID); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	if err := r.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestMetadataFailureIsExplicit(t *testing.T) {
	p := fixture(t, func(context.Context, *ai.Model, *ai.Context, ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		return textMessage("done"), nil
	})
	path := filepath.Join(t.TempDir(), "runs.json")
	r, err := NewRuns(fixtureRunner(t, p, 1), path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Launch(deadline(t), "parent", fixtureRequest(t)); err == nil {
		t.Fatal("persistence failure hidden")
	}
	if err := r.Close(deadline(t)); err == nil {
		t.Fatal("shutdown hid persistence failure")
	}
}

func TestMalformedRunMetadata(t *testing.T) {
	p := fixture(t, func(context.Context, *ai.Model, *ai.Context, ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		return nil, errors.New("must not run")
	})
	path := filepath.Join(t.TempDir(), "runs.json")
	data, err := json.Marshal([]Run{{ID: "same", Parent: "parent", State: "nonsense"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewRuns(fixtureRunner(t, p, 1), path); err == nil {
		t.Fatal("invalid saved lifecycle accepted")
	}
}

func TestLaunchRacingParentSwitch(t *testing.T) {
	ctx := deadline(t)
	p := fixture(t, func(ctx context.Context, _ *ai.Model, _ *ai.Context, _ ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	r := testRuns(t, fixtureRunner(t, p, 2), "")
	req := fixtureRequest(t)
	r.ParentEvent("session_start", "old")
	admitted := make(chan Run, 24)
	var wg sync.WaitGroup
	for range 24 {
		wg.Go(func() {
			run, err := r.Launch(ctx, "old", req)
			if err == nil {
				admitted <- run
			}
		})
	}
	r.ParentEvent("session_start", "new")
	wg.Wait()
	close(admitted)
	for run := range admitted {
		if got := waitRun(t, r, "old", run.ID); got.State != "cancelled" {
			t.Fatalf("race left old work active: %+v", got)
		}
	}
	if _, err := r.Launch(ctx, "old", req); err == nil {
		t.Fatal("launch after switch admitted")
	}
}

func TestMetadataHasOneOwner(t *testing.T) {
	p := fixture(t, func(context.Context, *ai.Model, *ai.Context, ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		return textMessage("done"), nil
	})
	path := filepath.Join(t.TempDir(), "runs.json")
	r := testRuns(t, fixtureRunner(t, p, 1), path)
	candidate := testRuns(t, fixtureRunner(t, p, 1), path)
	if _, err := candidate.Launch(deadline(t), "parent", fixtureRequest(t)); !errors.Is(err, errMetadataOwned) {
		t.Fatalf("second instance admitted work: %v", err)
	}
	if err := candidate.Close(deadline(t)); err != nil {
		t.Fatal(err)
	}
	if err := r.Close(deadline(t)); err != nil {
		t.Fatal(err)
	}
	replacement := testRuns(t, fixtureRunner(t, p, 1), path)
	if err := replacement.Close(deadline(t)); err != nil {
		t.Fatal(err)
	}
}

func TestConcurrentShutdownAndLookup(t *testing.T) {
	ctx := deadline(t)
	started := make(chan struct{}, 2)
	p := fixture(t, func(ctx context.Context, _ *ai.Model, _ *ai.Context, _ ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		started <- struct{}{}
		<-ctx.Done()
		return nil, ctx.Err()
	})
	r := testRuns(t, fixtureRunner(t, p, 2), "")
	run, err := r.Launch(ctx, "parent", fixtureRequest(t))
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("background didn't start")
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 15 {
				if _, err := r.Lookup("parent", run.ID); err != nil {
					t.Error(err)
				}
			}
		})
	}
	for range 3 {
		wg.Go(func() {
			if err := r.Close(ctx); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if got := waitRun(t, r, "parent", run.ID); got.State != "cancelled" {
		t.Fatalf("background survived shutdown: %+v", got)
	}
}

func TestBackgroundQueueIsBounded(t *testing.T) {
	ctx := deadline(t)
	started := make(chan struct{})
	p := fixture(t, func(ctx context.Context, _ *ai.Model, _ *ai.Context, _ ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	r := testRuns(t, fixtureRunner(t, p, 1), "")
	req := fixtureRequest(t)
	if _, err := r.Launch(ctx, "parent", req); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("didn't start")
	}
	for range maxQueued {
		if _, err := r.Launch(ctx, "parent", req); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := r.Launch(ctx, "parent", req); err == nil {
		t.Fatal("unbounded background queue")
	}
}

func TestStagedReplacementDefersMetadataOwnership(t *testing.T) {
	ctx := deadline(t)
	p := fixture(t, func(context.Context, *ai.Model, *ai.Context, ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		return textMessage("done"), nil
	})
	path := filepath.Join(t.TempDir(), "runs.json")
	original := testRuns(t, fixtureRunner(t, p, 1), path)
	previous, err := original.Foreground(ctx, "parent", fixtureRequest(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	candidate, err := NewRuns(fixtureRunner(t, p, 1), path)
	if err != nil {
		t.Fatalf("staged startup must not compete with original: %v", err)
	}
	defer func() {
		if err := candidate.Close(ctx); err != nil {
			t.Error(err)
		}
	}()
	candidate.ParentEvent("session_start", "parent")
	if err := os.WriteFile(path, []byte("invalid transient snapshot"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := candidate.Launch(ctx, "parent", fixtureRequest(t)); !errors.Is(err, errMetadataOwned) {
		t.Fatalf("standby read live metadata: %v", err)
	}
	if err := original.Close(ctx); err != nil {
		t.Fatal(err)
	}
	run, err := candidate.Foreground(ctx, "parent", fixtureRequest(t), nil)
	restored, lookupErr := candidate.Lookup("parent", previous.ID)
	if lookupErr != nil || !restored.ResultUnavailable {
		t.Fatalf("handoff lost previous metadata: %+v %v", restored, lookupErr)
	}
	if err != nil || run.State != "succeeded" {
		t.Fatalf("replacement failed after handoff: %+v %v", run, err)
	}
}

func TestCompletionDeliveryOnceAndRetrievalFallback(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprint(fail), func(t *testing.T) {
			p := fixture(t, func(context.Context, *ai.Model, *ai.Context, ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
				return textMessage("completed child"), nil
			})
			r := testRuns(t, fixtureRunner(t, p, 2), "")
			var calls atomic.Int32
			delivered := make(chan struct{})
			r.SetCompletionSender(func(ctx context.Context, run Run) error {
				calls.Add(1)
				if run.Parent != "parent" || run.Result.Output != "completed child" {
					t.Error("wrong completion")
				}
				close(delivered)
				if fail {
					return errors.New("delivery failed")
				}
				return nil
			})
			req := fixtureRequest(t)
			req.Notify = true
			run, err := r.Launch(deadline(t), "parent", req)
			if err != nil {
				t.Fatal(err)
			}
			select {
			case <-delivered:
			case <-deadline(t).Done():
				t.Fatal("completion never delivered")
			}
			if err := r.Close(deadline(t)); err != nil {
				t.Fatal(err)
			}
			for range 3 {
				run, err = r.Lookup("parent", run.ID)
				if err != nil {
					t.Fatal(err)
				}
			}
			want := "delivered"
			if fail {
				want = "failed"
			}
			if calls.Load() != 1 || run.Delivery != want || run.Result.Output != "completed child" {
				t.Fatalf("completion or fallback lost: %+v calls=%d", run, calls.Load())
			}
		})
	}
}

func TestCompletionDoesNotNotifyReplacement(t *testing.T) {
	started := make(chan struct{})
	p := fixture(t, func(ctx context.Context, _ *ai.Model, _ *ai.Context, _ ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	r := testRuns(t, fixtureRunner(t, p, 1), "")
	var calls atomic.Int32
	r.SetCompletionSender(func(context.Context, Run) error { calls.Add(1); return nil })
	req := fixtureRequest(t)
	req.Notify = true
	run, err := r.Launch(deadline(t), "origin", req)
	if err != nil {
		t.Fatal(err)
	}
	<-started
	r.ParentEvent("session_start", "replacement")
	if err := r.Close(deadline(t)); err != nil {
		t.Fatal(err)
	}
	status, err := r.Lookup("origin", run.ID)
	if err != nil || status.State != "cancelled" || calls.Load() != 0 {
		t.Fatalf("switched child notified: %+v %v calls=%d", status, err, calls.Load())
	}
}

func TestShutdownJoinsPendingCompletion(t *testing.T) {
	p := fixture(t, func(context.Context, *ai.Model, *ai.Context, ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		return textMessage("ready"), nil
	})
	r := testRuns(t, fixtureRunner(t, p, 1), "")
	entered := make(chan struct{})
	joined := make(chan struct{})
	r.SetCompletionSender(func(ctx context.Context, _ Run) error { close(entered); <-ctx.Done(); close(joined); return ctx.Err() })
	req := fixtureRequest(t)
	req.Notify = true
	run, err := r.Launch(deadline(t), "parent", req)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-deadline(t).Done():
		t.Fatal("delivery did not start")
	}
	if err := r.Close(deadline(t)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-joined:
	default:
		t.Fatal("shutdown left delivery worker alive")
	}
	status, err := r.Lookup("parent", run.ID)
	if err != nil || status.Delivery != "failed" || status.Result.Output != "ready" {
		t.Fatalf("shutdown lost retrieval fallback: %+v %v", status, err)
	}
}

func TestPIDNamespaceMatchesProcLink(t *testing.T) {
	link, err := os.Readlink("/proc/self/ns/pid")
	if errors.Is(err, os.ErrNotExist) {
		t.Skip("no pid namespaces on this system")
	}
	if err != nil {
		t.Fatal(err)
	}
	ns, err := PIDNamespace()
	if err != nil || ns == "" || "pid:["+ns+"]" != link {
		t.Fatalf("PIDNamespace() = %q, %v; link %q", ns, err, link)
	}
	if MetadataPath("cfg", ns, 2) == MetadataPath("cfg", "", 2) {
		t.Fatal("namespace missing from metadata path")
	}
}

func TestIndependentHostsShareConfigurationWithoutRegistryContention(t *testing.T) {
	p := fixture(t, func(context.Context, *ai.Model, *ai.Context, ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		return textMessage("host-local result"), nil
	})
	config := t.TempDir()
	first := testRuns(t, fixtureRunner(t, p, 1), MetadataPath(config, "", 101))
	second := testRuns(t, fixtureRunner(t, p, 1), MetadataPath(config, "", 202))
	// Sandboxed hosts each run as PID 2 inside their own PID namespace.
	third := testRuns(t, fixtureRunner(t, p, 1), MetadataPath(config, "4026532101", 2))
	fourth := testRuns(t, fixtureRunner(t, p, 1), MetadataPath(config, "4026532202", 2))
	for _, registry := range []*Runs{first, second, third, fourth} {
		run, err := registry.Foreground(deadline(t), "parent", fixtureRequest(t), nil)
		if err != nil || run.State != "succeeded" {
			t.Fatalf("independent host blocked: %+v %v", run, err)
		}
	}
}
