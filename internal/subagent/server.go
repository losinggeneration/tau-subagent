package subagent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/losinggeneration/tau/agent/plugins/proto"
)

// Server implements Tau's native plugin protocol for delegation and run management.
type Server struct {
	proto.UnimplementedPluginServer
	runs      *Runs
	agentsDir string
	progress  func(context.Context, string, string) error
}

// NewServer wires user agent discovery and optional host progress delivery.
func NewServer(runs *Runs, agentsDir string, progress func(context.Context, string, string) error) *Server {
	return &Server{runs: runs, agentsDir: agentsDir, progress: progress}
}

// Initialize negotiates the native plugin API version.
func (s *Server) Initialize(_ context.Context, req *proto.InitRequest) (*proto.InitResponse, error) {
	if req.SessionId != "" {
		s.runs.ParentEvent("session_start", req.SessionId)
	}
	return &proto.InitResponse{ApiVersion: "1"}, nil
}

// ListRegistrations exposes delegation and run management tools.
func (s *Server) ListRegistrations(context.Context, *proto.ListRegistrationsRequest) (*proto.Registrations, error) {
	agents, err := discoverAgents(s.agentsDir)
	if err != nil {
		return nil, fmt.Errorf("discover registered agents: %w", err)
	}
	names := make([]string, 0, len(agents))
	descriptions := make([]string, 0, len(agents))
	for _, a := range agents {
		names = append(names, a.Name)
		description := a.Name
		if a.Description != "" {
			description += ": " + a.Description
		}
		description += " (default model: " + a.Model + ")"
		if len(a.AlternativeModels) > 0 {
			description += "; retry candidates (quota/auth unverified): " + strings.Join(a.AlternativeModels, ", ")
		}
		descriptions = append(descriptions, description)
	}
	field := map[string]any{"type": "string", "description": "Configured agent name. No built-in or default names. Available agents: " + strings.Join(descriptions, "; ")}
	if len(names) > 0 {
		field["enum"] = names
	} else {
		field["description"] = "No agents configured. Add a user agent definition and reload tau-subagent."
	}
	encoded, err := json.Marshal(field)
	if err != nil {
		return nil, fmt.Errorf("encode agent catalog: %w", err)
	}
	agentSchema := string(encoded)
	modelSchema := `{"type":"string","description":"Optional provider/model override for this child only. Omit to use the agent default; useful when retrying after provider quota exhaustion.","pattern":"^[^/\\s]+/[^\\s]+$"}`
	modeSchema := `"foreground":{"type":"boolean","default":false,"description":"Default false: return a background run ID immediately so the parent tool call need not wait. Set true only for known-quick jobs to wait for the result; long jobs risk parent tool-call timeout. Conflicts with notify:true."},"notify":{"type":"boolean","default":false,"description":"Prefer true for background work: sends one completion with the result per child to the originating parent, starting a new turn if idle or delivering steering at the next agent-loop boundary if busy. Review completions before starting more work and adjust your plan as needed. Continue independent work without duplicating the delegated task; do not poll status/result or run sleep to wait. Conflicts with foreground:true. Cancelled runs do not notify. False requires explicit result retrieval."}`
	return &proto.Registrations{EventSubscriptions: []string{"session_start", "session_shutdown"}, Tools: []*proto.ToolRegistration{{
		Name: "subagent", Description: "Delegate to an independent child session. Runs in background by default; prefer notify:true for completion steering while you work. Use foreground:true only for known-quick jobs. The working directory is not a sandbox.",
		Parameters: map[string]string{"type": "object", "required": `["agent","task","cwd"]`, "additionalProperties": "false", "properties": `{"agent":` + agentSchema + `,"model":` + modelSchema + `,"task":{"type":"string"},"cwd":{"type":"string","description":"Absolute child working directory."},` + modeSchema + `}`},
	}, {
		Name: "subagent_run", Description: "Query status, retrieve a result, or cancel an originating session's run by ID.",
		Parameters: map[string]string{"type": "object", "required": `["id","action"]`, "additionalProperties": "false", "properties": `{"id":{"type":"string"},"action":{"type":"string","enum":["status","result","cancel"]}}`},
	}, {
		Name: "subagent_parallel", Description: "Delegate 1–16 independent tasks in background by default; results keep input order. Prefer notify:true for completion steering while you work; use foreground:true only for known-quick jobs.",
		Parameters: map[string]string{"type": "object", "required": `["tasks"]`, "additionalProperties": "false", "properties": `{"tasks":{"type":"array","minItems":1,"maxItems":16,"items":{"type":"object","required":["agent","task","cwd"],"additionalProperties":false,"properties":{"agent":` + agentSchema + `,"model":` + modelSchema + `,"task":{"type":"string"},"cwd":{"type":"string"}}}},` + modeSchema + `}`},
	}}}, nil
}

// ExecuteTool runs a single child and reports bounded output and available usage.
func (s *Server) ExecuteTool(ctx context.Context, call *proto.ToolCall) (*proto.ToolResult, error) {
	failure := func(err error) (*proto.ToolResult, error) {
		message := truncate(err.Error(), maxProgressBytes)
		return &proto.ToolResult{IsError: true, Output: message, ErrorMessage: message}, nil
	}
	if call.SessionId == "" {
		return failure(errors.New("originating session is required"))
	}
	if call.ToolName == "subagent_run" {
		var args struct {
			ID     string `json:"id"`
			Action string `json:"action"`
		}
		if err := decodeArguments(call.Arguments, &args); err != nil {
			return failure(err)
		}
		var run Run
		var err error
		switch args.Action {
		case "status", "result":
			run, err = s.runs.Lookup(call.SessionId, args.ID)
		case "cancel":
			run, err = s.runs.Cancel(call.SessionId, args.ID)
		default:
			return failure(errors.New("unknown run action"))
		}
		if err != nil {
			return failure(err)
		}
		return runResponse(run, args.Action == "result")
	}
	if call.ToolName == "subagent_parallel" {
		return s.parallel(ctx, call)
	}
	if call.ToolName != "subagent" {
		return failure(errors.New("unknown tool"))
	}
	var args struct {
		Agent      string  `json:"agent"`
		Model      *string `json:"model"`
		Task       string  `json:"task"`
		CWD        string  `json:"cwd"`
		Foreground bool    `json:"foreground"`
		Notify     bool    `json:"notify"`
	}
	if err := decodeArguments(call.Arguments, &args); err != nil {
		return failure(err)
	}
	a, err := s.agentForCall(args.Agent, args.Model)
	if err != nil {
		return failure(err)
	}
	if args.Notify && args.Foreground {
		return failure(errors.New("notify conflicts with foreground:true"))
	}
	req := Request{Agent: a, Task: args.Task, CWD: args.CWD, Notify: args.Notify}
	if !args.Foreground {
		run, err := s.runs.Launch(ctx, call.SessionId, req)
		if err != nil {
			return failure(err)
		}
		return runResponse(run, false)
	}
	ctx, cancel := context.WithTimeout(ctx, 14*time.Minute)
	defer cancel()
	var progressErr error
	var progress Progress
	if s.progress != nil {
		progress = func(ctx context.Context, line string) {
			delivery, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			if err := s.progress(delivery, call.ToolCallId, line); err != nil && ctx.Err() == nil && progressErr == nil {
				progressErr = err
			}
		}
	}
	run, err := s.runs.Foreground(ctx, call.SessionId, req, progress)
	if err != nil {
		return failure(err)
	}
	if progressErr != nil {
		run.Result.ProgressDropped++
	}
	return runResponse(run, true)
}

// Shutdown cancels children and waits within both the host and plugin deadline.
func (s *Server) Shutdown(ctx context.Context, _ *proto.ShutdownRequest) (*proto.ShutdownResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := s.runs.Close(ctx); err != nil {
		return &proto.ShutdownResponse{Error: err.Error()}, nil
	}
	return &proto.ShutdownResponse{Graceful: true}, nil
}

func decodeArguments(text string, target any) error {
	decoder := json.NewDecoder(strings.NewReader(text))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return fmt.Errorf("decode arguments: %w", err)
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return errors.New("expected one arguments object")
	}
	return nil
}

func runResponse(run Run, includeResult bool) (*proto.ToolResult, error) {
	if !includeResult {
		run.Result = Result{}
	}
	encoded, err := json.Marshal(run)
	if err != nil {
		return nil, fmt.Errorf("encode run: %w", err)
	}
	response := &proto.ToolResult{Output: string(encoded), StructuredContent: string(encoded)}
	if includeResult {
		response.Output = run.Result.Output
		if !terminal(run.State) {
			response.IsError = true
			response.ErrorMessage = "run has not finished"
		} else if run.ResultUnavailable {
			response.IsError = true
			response.ErrorMessage = "result unavailable after plugin restart"
		} else if run.State != "succeeded" {
			response.IsError = true
			response.ErrorMessage = run.Error
			if response.ErrorMessage == "" {
				response.ErrorMessage = run.State
			}
		}
		if response.IsError {
			response.Output = truncate(response.ErrorMessage, maxProgressBytes) + "\n" + response.Output
			if len(run.Result.RetryModels) > 0 {
				response.Output += "\nRetry candidates (registry-known; credentials, quota and compatibility unverified). Submit a new call with model set to one of: " + strings.Join(run.Result.RetryModels, ", ")
			}
		}
		if run.SessionLog != "" {
			response.Output += "\nSession log: " + run.SessionLog
		}
	}
	return response, nil
}

// OnEvent cancels runs when the parent ends or a replacement session starts.
func (s *Server) OnEvent(_ context.Context, event *proto.Event) (*proto.EventResponse, error) {
	if event.SessionId == "" {
		return nil, errors.New("lifecycle event requires a session ID")
	}
	s.runs.ParentEvent(event.Name, event.SessionId)
	return &proto.EventResponse{}, nil
}

// parallel reuses the single-run lifecycle; the batch isn't a transaction.
// All definitions and requests are validated before admitting the first run.
func (s *Server) parallel(ctx context.Context, call *proto.ToolCall) (*proto.ToolResult, error) {
	var args struct {
		Tasks []struct {
			Agent string  `json:"agent"`
			Model *string `json:"model"`
			Task  string  `json:"task"`
			CWD   string  `json:"cwd"`
		} `json:"tasks"`
		Foreground bool `json:"foreground"`
		Notify     bool `json:"notify"`
	}
	failure := func(err error) (*proto.ToolResult, error) {
		message := truncate(err.Error(), maxProgressBytes)
		return &proto.ToolResult{IsError: true, Output: message, ErrorMessage: message}, nil
	}
	if err := decodeArguments(call.Arguments, &args); err != nil {
		return failure(err)
	}
	if len(args.Tasks) < 1 || len(args.Tasks) > 16 {
		return failure(errors.New("tasks must contain 1–16 requests"))
	}
	if args.Notify && args.Foreground {
		return failure(errors.New("notify conflicts with foreground:true"))
	}
	requests := make([]Request, len(args.Tasks))
	for i, task := range args.Tasks {
		a, err := s.agentForCall(task.Agent, task.Model)
		if err != nil {
			return failure(err)
		}
		req := Request{Agent: a, Task: task.Task, CWD: task.CWD, Notify: args.Notify}
		if err := validateRequest(req); err != nil {
			return failure(err)
		}
		requests[i] = req
	}
	ctx, cancel := context.WithTimeout(ctx, 14*time.Minute)
	defer cancel()
	type item struct {
		Run   Run    `json:"run"`
		Error string `json:"error,omitempty"`
	}
	results := make([]item, len(requests))
	execute := func(i int) {
		var run Run
		var err error
		if !args.Foreground {
			run, err = s.runs.Launch(ctx, call.SessionId, requests[i])
		} else {
			var progress Progress
			var dropped int
			if s.progress != nil {
				progress = func(ctx context.Context, line string) {
					delivery, cancel := context.WithTimeout(ctx, time.Second)
					defer cancel()
					if err := s.progress(delivery, call.ToolCallId, fmt.Sprintf("task %d: %s", i+1, line)); err != nil {
						dropped++
					}
				}
			}
			run, err = s.runs.Foreground(ctx, call.SessionId, requests[i], progress)
			run.Result.ProgressDropped += dropped
		}
		if !args.Foreground {
			run.Result = Result{}
		}
		results[i].Run = run
		if err != nil {
			results[i].Error = truncate(err.Error(), maxProgressBytes)
		}
	}
	if !args.Foreground {
		for i := range requests {
			execute(i)
		}
	} else {
		var wg sync.WaitGroup
		for i := range requests {
			wg.Go(func() { execute(i) })
		}
		wg.Wait()
	}
	failed := false
	for _, item := range results {
		failed = failed || item.Error != "" || args.Foreground && item.Run.State != "succeeded"
	}
	encoded, err := json.Marshal(results)
	if err != nil {
		return nil, fmt.Errorf("encode parallel results: %w", err)
	}
	return &proto.ToolResult{Output: string(encoded), StructuredContent: string(encoded), IsError: failed}, nil
}

// agentForCall copies the definition before applying an explicit model override.
// Tau resolves availability and credentials through the ordinary child runtime.
func (s *Server) agentForCall(name string, model *string) (Agent, error) {
	a, err := LoadAgent(s.agentsDir, name)
	if err != nil {
		return Agent{}, err
	}
	if model != nil {
		if !qualifiedModel(*model) {
			return Agent{}, errors.New("model override must be a nonempty provider/model identifier")
		}
		if *model != a.Model && qualifiedModel(a.Model) {
			a.AlternativeModels = append([]string{a.Model}, a.AlternativeModels...)
			if len(a.AlternativeModels) > 8 {
				a.AlternativeModels = a.AlternativeModels[:8]
			}
		}
		a.Model = *model
	}
	return a, nil
}
