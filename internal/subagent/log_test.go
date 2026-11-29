package subagent

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/losinggeneration/tau/agent/session"
	"github.com/losinggeneration/tau/ai"
)

// parentSession writes a parent session file the way a Tau host would.
func parentSession(t *testing.T, root string) (id, path string) {
	t.Helper()
	storage, err := session.NewStorageAt(root)
	if err != nil {
		t.Fatal(err)
	}
	header := session.NewHeader(t.TempDir(), nil, nil, "parent")
	w, err := storage.Create(header)
	if err != nil {
		t.Fatal(err)
	}
	path = w.Path()
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return header.ID, path
}

func readLog(t *testing.T, run Run) (session.Header, string) {
	t.Helper()
	header, err := session.ReadHeader(run.SessionLog)
	if err != nil {
		t.Fatalf("read log header for %+v: %v", run, err)
	}
	data, err := os.ReadFile(run.SessionLog)
	if err != nil {
		t.Fatal(err)
	}
	return header, string(data)
}

func requireContains(t *testing.T, text string, wants ...string) {
	t.Helper()
	for _, want := range wants {
		if !strings.Contains(text, want) {
			t.Errorf("log missing %q:\n%s", want, text)
		}
	}
}

func TestChildLogLivesWithParent(t *testing.T) {
	ctx := deadline(t)
	var calls atomic.Int32
	p := fixture(t, func(context.Context, *ai.Model, *ai.Context, ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		if calls.Add(1) == 1 {
			return toolMessage("read", "/does/not/exist"), nil
		}
		return nil, errors.New("upstream said boom")
	})
	root := t.TempDir()
	parent, parentPath := parentSession(t, root)
	runs := testRuns(t, fixtureRunner(t, p, 1), "")
	runs.SetSessionLogs(root)
	req := fixtureRequest(t)
	req.Task = "the delegated task"
	run, err := runs.Foreground(ctx, parent, req, nil)
	if err != nil {
		t.Fatal(err)
	}
	if run.State != "failed" || run.SessionID == "" {
		t.Fatalf("unexpected run: %+v", run)
	}
	want := filepath.Join(filepath.Dir(parentPath), parent+".subagents") + string(filepath.Separator)
	if !strings.HasPrefix(run.SessionLog, want) {
		t.Fatalf("log %q is not under %q", run.SessionLog, want)
	}
	header, text := readLog(t, run)
	if header.ID != run.SessionID || header.ParentSession == nil || *header.ParentSession != parent || header.CWD != req.CWD {
		t.Fatalf("bad header: %+v", header)
	}
	requireContains(t, text, "the delegated task", "You are a worker.", `"name":"read"`, "/does/not/exist", `"isError":true`,
		"upstream said boom", `"custom_type":"subagent_run"`, `"custom_type":"subagent_outcome"`, `"state":"failed"`, run.ID)
	reader, err := session.ReadFile(run.SessionLog)
	if err != nil {
		t.Fatal(err)
	}
	var model string
	for _, entry := range reader.Entries() {
		if entry.Type == session.EntryTypeModelChange {
			model = *entry.Provider + "/" + *entry.Model
		}
	}
	if model != "probe/worker" {
		t.Errorf("recorded model = %q", model)
	}
	storage, err := session.NewStorageAt(root)
	if err != nil {
		t.Fatal(err)
	}
	listed, err := storage.ListCWD(req.CWD)
	if err != nil || len(listed) != 0 {
		t.Fatalf("child must not be resumable from its cwd: %+v, %v", listed, err)
	}
}

func TestChildLogOutcomes(t *testing.T) {
	ctx := deadline(t)
	started := make(chan struct{}, 2)
	p := fixture(t, func(ctx context.Context, _ *ai.Model, prompt *ai.Context, _ ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		if last := prompt.Messages[len(prompt.Messages)-1]; messageText(last) == "block" {
			started <- struct{}{}
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return textMessage("child answer"), nil
	})
	root := t.TempDir()
	parent, _ := parentSession(t, root)
	runs := testRuns(t, fixtureRunner(t, p, 1), "")
	runs.SetSessionLogs(root)

	t.Run("succeeded", func(t *testing.T) {
		run, err := runs.Foreground(ctx, parent, fixtureRequest(t), nil)
		if err != nil {
			t.Fatal(err)
		}
		_, text := readLog(t, run)
		requireContains(t, text, "child answer", `"state":"succeeded"`)
	})
	t.Run("setup failure", func(t *testing.T) {
		req := fixtureRequest(t)
		req.CWD = filepath.Join(req.CWD, "missing")
		req.Task = "never sent"
		run, err := runs.Foreground(ctx, parent, req, nil)
		if err != nil {
			t.Fatal(err)
		}
		_, text := readLog(t, run)
		requireContains(t, text, "never sent", `"state":"failed"`, "create child session")
	})
	t.Run("cancelled", func(t *testing.T) {
		req := fixtureRequest(t)
		req.Task = "block"
		running, err := runs.Launch(ctx, parent, req)
		if err != nil {
			t.Fatal(err)
		}
		if running.SessionID == "" || running.SessionLog == "" {
			t.Fatalf("launch response lacks log: %+v", running)
		}
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("child did not start")
		}
		// The second worker waits for the single runner slot.
		waiting, err := runs.Launch(ctx, parent, req)
		if err != nil {
			t.Fatal(err)
		}
		for _, id := range []string{waiting.ID, running.ID} {
			if _, err := runs.Cancel(parent, id); err != nil {
				t.Fatal(err)
			}
			_, text := readLog(t, waitRun(t, runs, parent, id))
			requireContains(t, text, `"state":"cancelled"`)
			if n := strings.Count(text, `"custom_type":"subagent_outcome"`); n != 1 {
				t.Errorf("%d outcome entries", n)
			}
		}
	})
}

func TestChildLogWithoutParentFile(t *testing.T) {
	ctx := deadline(t)
	p := fixture(t, func(context.Context, *ai.Model, *ai.Context, ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		return textMessage("ok"), nil
	})
	root := t.TempDir()
	runs := testRuns(t, fixtureRunner(t, p, 1), "")
	runs.SetSessionLogs(root)
	req := fixtureRequest(t)
	run, err := runs.Foreground(ctx, "unsaved-parent", req, nil)
	if err != nil {
		t.Fatal(err)
	}
	storage, err := session.NewStorageAt(root)
	if err != nil {
		t.Fatal(err)
	}
	want := filepath.Join(storage.DirForCWD(req.CWD), "unsaved-parent.subagents") + string(filepath.Separator)
	if run.State != "succeeded" || !strings.HasPrefix(run.SessionLog, want) {
		t.Fatalf("run = %+v, want log under %q", run, want)
	}
}

func TestChildLogRejectsUnsafeParent(t *testing.T) {
	p := fixture(t, nil)
	runs := testRuns(t, fixtureRunner(t, p, 1), "")
	runs.SetSessionLogs(t.TempDir())
	for _, parent := range []string{"..", "a/../../b"} {
		if _, err := runs.Launch(deadline(t), parent, fixtureRequest(t)); err == nil {
			t.Errorf("admitted parent %q", parent)
		}
	}
}

func TestChildLogIdentitySurvivesRestart(t *testing.T) {
	ctx := deadline(t)
	p := fixture(t, func(context.Context, *ai.Model, *ai.Context, ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		return textMessage("ok"), nil
	})
	root := t.TempDir()
	path := filepath.Join(t.TempDir(), "runs.json")
	first, err := NewRuns(fixtureRunner(t, p, 1), path)
	if err != nil {
		t.Fatal(err)
	}
	first.SetSessionLogs(root)
	run, err := first.Foreground(ctx, "parent", fixtureRequest(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Close(ctx); err != nil {
		t.Fatal(err)
	}
	restored, err := testRuns(t, fixtureRunner(t, p, 1), path).Lookup("parent", run.ID)
	if err != nil || restored.SessionID != run.SessionID || restored.SessionLog != run.SessionLog {
		t.Fatalf("restored = %+v, %v", restored, err)
	}
}
