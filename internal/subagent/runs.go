package subagent

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/gofrs/flock"
)

const maxRuns = 128
const maxQueued = 64

var errMetadataOwned = errors.New("this host's run metadata is owned by its previous plugin instance; retry after reload completes")

// Run records ownership and state without retaining the task or agent prompt.
type Run struct {
	Delivery          string `json:"delivery,omitempty"`
	ID                string `json:"id"`
	Parent            string `json:"parent"`
	Agent             string `json:"agent"`
	State             string `json:"state"`
	Error             string `json:"error,omitempty"`
	Result            Result `json:"result"`
	Interrupted       bool   `json:"interrupted,omitempty"`
	ResultUnavailable bool   `json:"result_unavailable,omitempty"`
	SessionID         string `json:"session_id,omitempty"`
	SessionLog        string `json:"session_log,omitempty"`
}

type runEntry struct {
	Run
	ctx       context.Context
	cancel    context.CancelFunc
	req       Request
	executing bool
	settled   bool
}

// Runs owns background workers and the bounded run registry. All execution,
// including foreground calls, uses the runner's shared semaphore.
type Runs struct {
	mu             sync.Mutex
	runner         *Runner
	entries        map[string]*runEntry
	order          []string
	queue          chan *runEntry
	ctx            context.Context
	cancel         context.CancelFunc
	done           chan struct{}
	activeParent   string
	parentKnown    bool
	closed         bool
	path           string
	foreground     int
	foregroundIdle chan struct{}
	storageErr     error
	closeErr       error
	closeFinished  bool
	fileLock       *flock.Flock
	completion     func(context.Context, Run) error
	metadataOwned  bool
	sessionsRoot   string
}

// NewRuns restores metadata and starts a bounded background worker group.
// An empty path disables persistence. Outputs and usage are never persisted.
func NewRuns(runner *Runner, path string) (*Runs, error) {
	ctx, cancel := context.WithCancel(context.Background())
	r := &Runs{runner: runner, entries: make(map[string]*runEntry), queue: make(chan *runEntry, maxQueued), ctx: ctx, cancel: cancel, done: make(chan struct{}), path: path}
	if path != "" {
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			cancel()
			return nil, fmt.Errorf("create run directory: %w", err)
		}
		r.fileLock = flock.New(path + ".lock")
		// Tau stages a replacement before shutting down the previous instance.
		// Stand by without reading or writing its metadata until the first call.
		if err := r.acquireMetadataLocked(); err != nil && !errors.Is(err, errMetadataOwned) {
			cancel()
			return nil, errors.Join(err, r.fileLock.Close())
		}
	}

	r.foregroundIdle = make(chan struct{})
	close(r.foregroundIdle)
	var wg sync.WaitGroup
	for range cap(runner.slots) {
		wg.Go(func() {
			for {
				select {
				case <-ctx.Done():
					return
				case entry := <-r.queue:
					r.execute(entry, nil)
				}
			}
		})
	}
	go func() { wg.Wait(); close(r.done) }()
	return r, nil
}

// acquireMetadataLocked restores only after exclusive ownership is obtained.
// A staged or simultaneous instance must not observe a live owner's snapshot.
func (r *Runs) acquireMetadataLocked() error {
	if r.path == "" || r.metadataOwned || r.closed {
		return nil
	}
	locked, err := r.fileLock.TryLock()
	if err != nil {
		return fmt.Errorf("lock run metadata: %w", err)
	}
	if !locked {
		return errMetadataOwned
	}
	if err := r.restore(); err != nil {
		clear(r.entries)
		r.order = nil
		return errors.Join(err, r.fileLock.Unlock())
	}
	r.metadataOwned = true
	return nil
}

func (r *Runs) saveLocked() error {
	if r.path == "" || !r.metadataOwned {
		return nil
	}
	saved := make([]Run, 0, len(r.order))
	for _, id := range r.order {
		run := r.entries[id].Run
		// Only identity and lifecycle survive a restart, not model-generated data.
		run.Result = Result{}
		run.Error = ""
		run.Delivery = ""
		run.ResultUnavailable = true
		saved = append(saved, run)
	}
	data, err := json.Marshal(saved)
	if err != nil {
		return fmt.Errorf("encode run metadata: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(r.path), 0o700); err != nil {
		return fmt.Errorf("create metadata directory: %w", err)
	}
	tmp, err := os.CreateTemp(filepath.Dir(r.path), ".runs-*")
	if err != nil {
		return fmt.Errorf("create metadata file: %w", err)
	}
	name := tmp.Name()
	if _, err = tmp.Write(data); err != nil {
		err = errors.Join(err, tmp.Close())
	} else {
		err = tmp.Close()
	}
	if err == nil {
		err = os.Rename(name, r.path)
	}
	if err != nil {
		return errors.Join(fmt.Errorf("write run metadata: %w", err), os.Remove(name))
	}
	return nil
}

func terminal(state string) bool {
	return state == "succeeded" || state == "failed" || state == "cancelled"
}

func (r *Runs) admit(ctx context.Context, parent string, req Request, background bool) (*runEntry, error) {
	if err := req.Agent.validate(); err != nil {
		return nil, err
	}
	if err := validateRequest(req); err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, errors.New("run registry is shut down")
	}
	if r.storageErr != nil {
		return nil, fmt.Errorf("run metadata unavailable: %w", r.storageErr)
	}
	if parent == "" || r.parentKnown && r.activeParent != parent {
		return nil, errors.New("originating session is no longer active")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := r.acquireMetadataLocked(); err != nil {
		return nil, err
	}
	if background && len(r.queue) == cap(r.queue) {
		return nil, errors.New("background queue is full")
	}
	if len(r.entries) == maxRuns {
		evicted := false
		for i, id := range r.order {
			if r.entries[id].settled {
				delete(r.entries, id)
				r.order = append(r.order[:i], r.order[i+1:]...)
				evicted = true
				break
			}
		}
		if !evicted {
			return nil, errors.New("run registry is full")
		}
	}
	if !r.parentKnown {
		r.activeParent = parent
		r.parentKnown = true
	}
	base := ctx
	if background {
		base = r.ctx
	}
	runCtx, cancel := context.WithCancel(base)
	entry := &runEntry{Run: Run{ID: rand.Text(), Parent: parent, Agent: req.Agent.Name, State: "queued"}, ctx: runCtx, cancel: cancel, req: req}
	if r.sessionsRoot != "" {
		childLog, err := createLog(r.sessionsRoot, parent, entry.ID, req)
		if err != nil {
			cancel()
			return nil, err
		}
		entry.req.log = childLog
		entry.SessionID, entry.SessionLog = childLog.id, childLog.path
	}
	r.entries[entry.ID] = entry
	r.order = append(r.order, entry.ID)
	if err := r.saveLocked(); err != nil {
		delete(r.entries, entry.ID)
		r.order = r.order[:len(r.order)-1]
		cancel()
		r.storageErr = err
		return nil, err
	}
	if background {
		r.queue <- entry
	} else {
		if r.foreground == 0 {
			r.foregroundIdle = make(chan struct{})
		}
		r.foreground++
	}
	return entry, nil
}

// SetCompletionSender configures bounded, session-addressed completion delivery.
// A sender must honor its context. Delivery is attempted once, without retries.
func (r *Runs) SetCompletionSender(sender func(context.Context, Run) error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.completion = sender
}

// SetSessionLogs records every child as a Tau session beside its parent's under
// root. Without it children are ephemeral.
func (r *Runs) SetSessionLogs(root string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sessionsRoot = root
}

// recordOutcome reports log failures without changing how the run ended.
func recordOutcome(childLog *childLog, run Run, cause error) {
	if childLog == nil {
		return
	}
	if err := childLog.finish(run, cause); err != nil {
		log.Printf("subagent run %s: %v", run.ID, err)
	}
}

// cancelLocked cancels unfinished work. Work no worker holds settles here.
func (r *Runs) cancelLocked(entry *runEntry) {
	if terminal(entry.State) {
		return
	}
	entry.cancel()
	if !entry.executing {
		entry.State = "cancelled"
		entry.settled = true
		recordOutcome(entry.req.log, entry.Run, ErrCancelled)
		entry.req = Request{}
	}
}

// Launch returns before provider work finishes and doesn't retain the RPC context.
func (r *Runs) Launch(ctx context.Context, parent string, req Request) (Run, error) {
	entry, err := r.admit(ctx, parent, req, true)
	if err != nil {
		return Run{}, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return snapshot(entry), nil
}

// Foreground registers and executes a caller-owned run.
func (r *Runs) Foreground(ctx context.Context, parent string, req Request, progress Progress) (Run, error) {
	req.Notify = false
	entry, err := r.admit(ctx, parent, req, false)
	if err != nil {
		return Run{}, err
	}
	defer func() {
		r.mu.Lock()
		r.foreground--
		if r.foreground == 0 {
			close(r.foregroundIdle)
		}
		r.mu.Unlock()
	}()
	r.execute(entry, progress)
	r.mu.Lock()
	defer r.mu.Unlock()
	return snapshot(entry), nil
}

func (r *Runs) execute(entry *runEntry, progress Progress) {
	r.mu.Lock()
	if terminal(entry.State) {
		r.mu.Unlock()
		return
	}
	entry.executing = true
	req := entry.req
	req.onRunning = func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		if !terminal(entry.State) {
			entry.State = "running"
			if err := r.saveLocked(); err != nil {
				r.storageErr = err
				entry.cancel()
			}
		}
	}
	r.mu.Unlock()
	result, err := r.runner.Run(entry.ctx, req, progress)
	r.mu.Lock()
	entry.settled = true
	entry.Result = result
	if entry.ctx.Err() != nil || errors.Is(err, ErrCancelled) {
		entry.State = "cancelled"
	} else if err != nil {
		entry.State = "failed"
	} else {
		entry.State = "succeeded"
	}
	if err != nil {
		entry.Error = truncate(err.Error(), maxProgressBytes)
	}
	recordOutcome(req.log, entry.Run, err)
	notify := entry.req.Notify
	entry.cancel()
	entry.req = Request{}
	if saveErr := r.saveLocked(); saveErr != nil {
		r.storageErr = saveErr
		entry.State = "failed"
		entry.Error = "failed to persist run metadata"
	}
	sender := r.completion
	notify = notify && !r.closed && entry.Parent == r.activeParent && entry.State != "cancelled"
	var completion Run
	if notify {
		entry.Delivery = "sending"
		entry.settled = false
		completion = snapshot(entry)
	}
	r.mu.Unlock()
	if notify {
		ctx, cancel := context.WithTimeout(r.ctx, 5*time.Second)
		var deliveryErr error
		if sender == nil {
			deliveryErr = errors.New("completion delivery unavailable")
		} else {
			deliveryErr = sender(ctx, completion)
		}
		cancel()
		r.mu.Lock()
		if deliveryErr != nil {
			entry.Delivery = "failed"
		} else {
			entry.Delivery = "delivered"
		}
		entry.settled = true
		r.mu.Unlock()
	}
}

// Lookup returns a snapshot only to the originating parent. It remains available
// after a switch but is never pushed into the replacement conversation.
func (r *Runs) Lookup(parent, id string) (Run, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.acquireMetadataLocked(); err != nil {
		return Run{}, err
	}
	entry := r.entries[id]
	if entry == nil || entry.Parent != parent {
		return Run{}, errors.New("run not found for originating session")
	}
	return snapshot(entry), nil
}

// Cancel requests cancellation; running remains running until cleanup settles.
func (r *Runs) Cancel(parent, id string) (Run, error) {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return Run{}, errors.New("run registry is shut down")
	}
	if err := r.acquireMetadataLocked(); err != nil {
		r.mu.Unlock()
		return Run{}, err
	}
	entry := r.entries[id]
	if entry == nil || entry.Parent != parent {
		r.mu.Unlock()
		return Run{}, errors.New("run not found for originating session")
	}
	r.cancelLocked(entry)
	if err := r.saveLocked(); err != nil {
		r.storageErr = err
		r.mu.Unlock()
		return Run{}, err
	}
	r.mu.Unlock()
	return r.Lookup(parent, id)
}

// ParentEvent applies lifecycle changes atomically with run admission. A new
// session_start may precede the old session_shutdown in Tau's switch path.
func (r *Runs) ParentEvent(name, parent string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return
	}
	switch name {
	case "session_start":
		r.activeParent = parent
		r.parentKnown = true
		for _, entry := range r.entries {
			if entry.Parent != parent {
				r.cancelLocked(entry)
			}
		}
	case "session_shutdown":
		r.parentKnown = true
		if r.activeParent == parent {
			r.activeParent = ""
		}
		for _, entry := range r.entries {
			if entry.Parent == parent {
				r.cancelLocked(entry)
			}
		}
	}
	if err := r.saveLocked(); err != nil {
		r.storageErr = err
	}
}

// Close stops admission, cancels work and joins background workers and children.
func (r *Runs) Close(ctx context.Context) error {
	r.mu.Lock()
	r.closed = true
	r.cancel()
	for _, entry := range r.entries {
		r.cancelLocked(entry)
	}
	foregroundIdle := r.foregroundIdle
	r.mu.Unlock()
	runnerErr := r.runner.Close(ctx)
	select {
	case <-r.done:
	case <-ctx.Done():
		return errors.Join(runnerErr, fmt.Errorf("join background workers: %w", ctx.Err()))
	}
	select {
	case <-foregroundIdle:
	case <-ctx.Done():
		return errors.Join(runnerErr, fmt.Errorf("join foreground runs: %w", ctx.Err()))
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closeFinished {
		return r.closeErr
	}
	saveErr := r.saveLocked()
	var lockErr error
	if r.fileLock != nil {
		lockErr = r.fileLock.Close()
		r.fileLock = nil
	}
	r.closeFinished = true
	r.closeErr = errors.Join(runnerErr, r.storageErr, saveErr, lockErr)
	return r.closeErr
}

func snapshot(entry *runEntry) Run {
	run := entry.Run
	run.Result.Usage = maps.Clone(run.Result.Usage)
	run.Result.RetryModels = slices.Clone(run.Result.RetryModels)
	if run.Result.Quota != nil {
		run.Result.Quota = new(*run.Result.Quota)
	}
	return run
}

func (r *Runs) restore() error {
	file, err := os.Open(r.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read run metadata: %w", err)
	}
	data, readErr := io.ReadAll(io.LimitReader(file, 1<<20+1))
	if err := errors.Join(readErr, file.Close()); err != nil {
		return fmt.Errorf("read run metadata: %w", err)
	}
	if len(data) > 1<<20 {
		return errors.New("run metadata exceeds size limit")
	}
	var saved []Run
	if err := json.Unmarshal(data, &saved); err != nil {
		return fmt.Errorf("decode run metadata: %w", err)
	}
	if len(saved) > maxRuns {
		return errors.New("run metadata exceeds retention limit")
	}
	for _, run := range saved {
		run.Result = Result{}
		run.ResultUnavailable = true
		run.Error = ""
		run.Delivery = ""
		if run.State == "queued" || run.State == "running" {
			run.State = "cancelled"
			run.Interrupted = true
			run.Error = "interrupted by plugin restart"
		}
		if run.ID == "" || run.Parent == "" || !terminal(run.State) || r.entries[run.ID] != nil {
			return errors.New("invalid saved run metadata")
		}
		r.entries[run.ID] = &runEntry{Run: run, settled: true}
		r.order = append(r.order, run.ID)
	}
	return nil
}

// MetadataPath scopes lifecycle metadata to the Tau process spawning the plugin.
// Reloaded plugins share a parent PID and PID namespace. Sandboxed hosts each
// run under the same PID in their own namespace, so pidNamespace keeps them
// apart; it is empty where namespaces don't exist.
// A full host restart does not recover a previous host's run registry.
func MetadataPath(config, pidNamespace string, hostPID int) string {
	host := fmt.Sprintf("host-%d", hostPID)
	if pidNamespace != "" {
		host = fmt.Sprintf("host-%s-%d", pidNamespace, hostPID)
	}
	return filepath.Join(config, "subagent", host, "runs.json")
}

// PIDNamespace identifies the caller's PID namespace by inode, or returns
// an empty string on systems without /proc/self/ns/pid.
func PIDNamespace() (string, error) {
	link, err := os.Readlink("/proc/self/ns/pid")
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("read pid namespace: %w", err)
	}
	inode, hasPrefix := strings.CutPrefix(link, "pid:[")
	inode, hasSuffix := strings.CutSuffix(inode, "]")
	if !hasPrefix || !hasSuffix || inode == "" {
		return "", fmt.Errorf("unexpected pid namespace link %q", link)
	}
	return inode, nil
}
