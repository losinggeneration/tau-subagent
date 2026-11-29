package subagent

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/losinggeneration/tau/ai"
	"github.com/losinggeneration/tau/sdk"
)

const (
	maxOutputBytes   = 64 << 10
	maxProgressBytes = 512
	progressBuffer   = 8
	cleanupTimeout   = 5 * time.Second
)

// ErrCancelled reports a run stopped by its caller or plugin shutdown.
var ErrCancelled = errors.New("run cancelled")

// ErrQuotaLimited reports a provider quota wait declined by this child.
var ErrQuotaLimited = errors.New("child quota limit reached")

// ErrProviderFailed reports a provider failure without exposing upstream diagnostics.
var ErrProviderFailed = errors.New("child provider failed; upstream diagnostic withheld")

// RuntimeOptions supplies instance configuration for a child. It must be safe
// to call concurrently and must not mutate process environment or registries.
type RuntimeOptions func(context.Context, string) (sdk.RuntimeOptions, error)

// Runner limits child concurrency and owns their shutdown context.
type Runner struct {
	options    RuntimeOptions
	newRuntime func(sdk.RuntimeOptions) (sdk.Runtime, error)
	slots      chan struct{}
	ctx        context.Context
	cancel     context.CancelFunc
	mu         sync.Mutex
	closed     bool
	active     int
	idle       chan struct{}
	cleanupErr error
}

// NewRunner creates a runner with a positive concurrency limit.
func NewRunner(options RuntimeOptions, limit int) (*Runner, error) {
	if options == nil || limit < 1 {
		return nil, errors.New("runtime options and a positive concurrency limit are required")
	}
	ctx, cancel := context.WithCancel(context.Background())
	idle := make(chan struct{})
	close(idle)
	return &Runner{options: options, newRuntime: sdk.NewRuntime, slots: make(chan struct{}, limit), ctx: ctx, cancel: cancel, idle: idle}, nil
}

// Request is one delegated task.
type Request struct {
	log       *childLog // nil makes the child ephemeral
	Notify    bool
	onRunning func()
	Agent     Agent
	Task      string
	CWD       string
}

// QuotaLimit contains safe retry timing reported by the SDK. It isn't a promise
// that the provider will admit a request at that time.
type QuotaLimit struct {
	Provider string `json:"provider,omitempty"`
	ResetsAt string `json:"resets_at,omitempty"`
}

// Result retains bounded output and usage only when the SDK reports it.
type Result struct {
	RetryModels     []string       `json:"retry_models,omitempty"`
	Quota           *QuotaLimit    `json:"quota,omitempty"`
	Output          string         `json:"output"`
	Truncated       bool           `json:"truncated,omitempty"`
	Usage           map[string]any `json:"usage,omitempty"`
	ProgressDropped int            `json:"progress_dropped,omitempty"`
}

// Progress receives bounded status lines. Implementations must honor ctx.
type Progress func(ctx context.Context, line string)

// Run creates an ephemeral child and drains its events, even after cancellation.
// Any tool error fails the delegation, even if the model later recovers.
func (r *Runner) Run(ctx context.Context, req Request, progress Progress) (result Result, err error) {
	if err := req.Agent.validate(); err != nil {
		return result, err
	}
	if err := validateRequest(req); err != nil {
		return result, err
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return result, errors.New("runner is shut down")
	}
	if r.active == 0 {
		r.idle = make(chan struct{})
	}
	r.active++
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		r.active--
		if r.active == 0 {
			close(r.idle)
		}
		r.mu.Unlock()
	}()
	ctx, cancel := context.WithCancel(ctx)
	stopShutdown := context.AfterFunc(r.ctx, cancel)
	defer stopShutdown()
	defer cancel()

	select {
	case r.slots <- struct{}{}:
	case <-ctx.Done():
		return result, errors.Join(ErrCancelled, context.Cause(ctx))
	}
	defer func() { <-r.slots }()
	if ctx.Err() != nil || r.ctx.Err() != nil {
		return result, errors.Join(ErrCancelled, context.Cause(ctx), context.Cause(r.ctx))
	}

	if req.onRunning != nil {
		req.onRunning()
	}
	if ctx.Err() != nil {
		return result, errors.Join(ErrCancelled, ctx.Err())
	}
	childCtx, stopChild := context.WithCancel(ctx)
	defer stopChild()
	child, err := r.openChild(childCtx, req)
	if err != nil {
		return result, err
	}
	defer func() {
		if closeErr := child.close(); closeErr != nil {
			err = errors.Join(err, closeErr)
			r.recordCleanup(closeErr)
		}
	}()
	events, err := child.session.SendText(childCtx, req.Task)
	if err != nil {
		return result, fmt.Errorf("send task: %w", err)
	}
	report, stop := startProgress(ctx, progress)
	declineQuota := func() {}
	if !req.Agent.WaitForQuota {
		declineQuota = stopChild
	}
	result, err = collect(events, report, declineQuota, req.Agent.WaitForQuota)
	result.ProgressDropped = stop()
	if errors.Is(err, ErrQuotaLimited) || errors.Is(err, ErrProviderFailed) {
		for _, model := range child.retryModels {
			provider, _, _ := strings.Cut(model, "/")
			if result.Quota != nil && provider == result.Quota.Provider {
				continue
			}
			result.RetryModels = append(result.RetryModels, model)
		}
	}
	if ctx.Err() != nil || r.ctx.Err() != nil {
		result.RetryModels = nil
		err = errors.Join(err, ErrCancelled, context.Cause(ctx), context.Cause(r.ctx))
	}
	return result, err
}

// Close rejects launches, cancels active and queued work, and waits for cleanup.
// A dependency that ignores cancellation can outlive the supplied deadline.
func (r *Runner) Close(ctx context.Context) error {
	r.mu.Lock()
	r.closed = true
	r.cancel()
	idle := r.idle
	r.mu.Unlock()
	select {
	case <-idle:
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.cleanupErr
	case <-ctx.Done():
		return fmt.Errorf("wait for child shutdown: %w", context.Cause(ctx))
	}
}

type child struct {
	retryModels []string
	runtime     sdk.Runtime
	session     sdk.Session
}

func (c *child) close() error {
	ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()
	var err error
	if c.session != nil {
		if closeErr := c.session.Close(ctx); closeErr != nil {
			err = fmt.Errorf("close child session: %w", closeErr)
		}
	}
	if closeErr := c.runtime.Close(ctx); closeErr != nil {
		err = errors.Join(err, fmt.Errorf("close child runtime: %w", closeErr))
	}
	return err
}

func (r *Runner) recordCleanup(err error) {
	if err == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.cleanupErr = errors.Join(r.cleanupErr, err)
}

func (r *Runner) openChild(ctx context.Context, req Request) (*child, error) {
	if err := req.Agent.validate(); err != nil {
		return nil, err
	}
	options, err := r.options(ctx, req.CWD)
	if err != nil {
		return nil, fmt.Errorf("configure child: %w", err)
	}
	if options.Settings == nil || options.Settings.HTTPProxy != "" {
		return nil, errors.New("child settings must be explicit and must not set a process-wide proxy")
	}
	options.PluginManager = nil
	options.CommandRegistry = nil
	options.NoContextFiles = false
	options.PreloadSkills = nil
	options.Telemetry = new(false)
	options.ArtifactLoader = emptyArtifacts{}
	sessionID := ""
	if req.log != nil {
		options.SessionsDir, sessionID = req.log.dir, req.log.id
	}
	runtime, err := r.newRuntime(options)
	if err != nil {
		return nil, fmt.Errorf("create child runtime: %w", err)
	}
	c := &child{runtime: runtime}
	registry := options.ModelRegistry
	if registry == nil {
		registry = ai.NewModelRegistry()
	}
	for _, candidate := range req.Agent.AlternativeModels {
		if candidate == req.Agent.Model || slices.Contains(c.retryModels, candidate) {
			continue
		}
		if _, err := registry.ResolveModel(candidate); err == nil {
			c.retryModels = append(c.retryModels, candidate)
		}
	}
	c.session, err = runtime.NewSession(ctx, sdk.SessionOptions{
		Model: req.Agent.Model, ThinkingLevel: req.Agent.Thinking,
		SystemPrompt: "Agent instructions:\n" + req.Agent.Prompt, AppendSystemPrompts: []string{},
		ToolAllowlist: req.Agent.Tools, CWD: req.CWD, ValidateCWD: true,
		SessionID: sessionID, NoSession: req.log == nil, ApproveProjectFiles: true,
	})
	// The SDK continues without a writer if it can't load the log.
	if err == nil && req.log != nil && !c.session.IsPersisted() {
		err = errors.New("session log could not be opened")
	}
	if err != nil {
		closeErr := c.close()
		r.recordCleanup(closeErr)
		return nil, errors.Join(fmt.Errorf("create child session: %w", err), closeErr)
	}
	return c, nil
}

func collect(events <-chan sdk.Event, report func(string), declineQuota func(), waitForQuota bool) (result Result, err error) {
	ended := false
	for event := range events {
		payload, _ := event.Payload.(map[string]any)
		switch event.Type {
		case "usage_limit_wait":
			report("provider quota limit reached")
			if !waitForQuota && result.Quota == nil {
				provider, _ := payload["provider"].(string)
				quota := &QuotaLimit{Provider: truncate(provider, maxProgressBytes)}
				if raw, ok := payload["resets_at"].(string); ok {
					if reset, parseErr := time.Parse(time.RFC3339, raw); parseErr == nil && !reset.IsZero() {
						quota.ResetsAt = reset.UTC().Format(time.RFC3339)
					}
				}
				result.Quota = quota
				quotaErr := ErrQuotaLimited
				if quota.ResetsAt != "" {
					quotaErr = fmt.Errorf("%w; provider reports reset at %s", ErrQuotaLimited, quota.ResetsAt)
				}
				err = errors.Join(err, quotaErr)
				declineQuota()
			}
		case "tool_call":
			report(fmt.Sprintf("running tool: %v", payload["name"]))
		case "tool_result":
			if payload["is_error"] == true && err == nil {
				err = errors.New("child tool failed")
			}
		case "error":
			if err == nil {
				err = ErrProviderFailed
			}
		case "message_end":
			if payload["role"] == "assistant" {
				text, _ := payload["content"].(string)
				result.Output = truncate(text, maxOutputBytes)
				result.Truncated = len(text) > maxOutputBytes
			}
		case "usage":
			// Keep provider-reported call usage, not the SDK's unconditional
			// session_end totals, which also appear when usage is unknown.
			usage, _ := payload["this_call"].(map[string]any)
			if result.Usage == nil {
				result.Usage = make(map[string]any)
			}
			for _, key := range []string{"input", "output", "cacheRead", "cacheWrite", "totalTokens", "cost_usd"} {
				if n, ok := number(usage[key]); ok {
					old, _ := number(result.Usage[key])
					result.Usage[key] = old + n
				}
			}
		case "session_end":
			ended = true
			if payload["aborted"] == true && result.Quota == nil {
				err = errors.Join(err, ErrCancelled)
			}
		}
	}
	if !ended {
		err = errors.Join(err, errors.New("child stream closed without session_end"))
	}
	return result, err
}

func number(value any) (float64, bool) {
	switch value := value.(type) {
	case int:
		return float64(value), true
	case float64:
		return value, true
	default:
		return 0, false
	}
}

func startProgress(ctx context.Context, progress Progress) (report func(string), stop func() int) {
	if progress == nil {
		return func(string) {}, func() int { return 0 }
	}
	ctx, cancel := context.WithCancel(ctx)
	lines := make(chan string, progressBuffer)
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			select {
			case line := <-lines:
				progress(ctx, line)
			case <-ctx.Done():
				return
			}
		}
	})
	var dropped int
	report = func(line string) {
		select {
		case lines <- truncate(line, maxProgressBytes):
		default:
			dropped++
		}
	}
	stop = func() int { cancel(); wg.Wait(); return dropped + len(lines) }
	return report, stop
}

func truncate(text string, limit int) string {
	if len(text) <= limit {
		return text
	}
	const marker = "\n[truncated]"
	cut := limit - len(marker)
	for cut > 0 && !utf8.RuneStart(text[cut]) {
		cut--
	}
	return text[:cut] + marker
}

func validateRequest(req Request) error {
	if strings.TrimSpace(req.Task) == "" || !filepath.IsAbs(req.CWD) {
		return errors.New("task and absolute cwd are required")
	}
	return nil
}
