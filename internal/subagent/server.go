package subagent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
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
	return &proto.Registrations{EventSubscriptions: []string{"session_start", "session_shutdown"}, Tools: []*proto.ToolRegistration{{
		Name: "subagent", Description: "Delegate to an independent child session, in the foreground or background. The working directory is not a sandbox.",
		Parameters: map[string]string{"type": "object", "required": `["agent","task","cwd"]`, "additionalProperties": "false", "properties": `{"agent":{"type":"string"},"task":{"type":"string"},"cwd":{"type":"string","description":"Absolute child working directory."},"background":{"type":"boolean","description":"Return a run ID promptly; retrieve the result explicitly."}}`},
	}, {
		Name: "subagent_run", Description: "Query status, retrieve a result, or cancel an originating session's run by ID.",
		Parameters: map[string]string{"type": "object", "required": `["id","action"]`, "additionalProperties": "false", "properties": `{"id":{"type":"string"},"action":{"type":"string","enum":["status","result","cancel"]}}`},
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
	if call.ToolName != "subagent" {
		return failure(errors.New("unknown tool"))
	}
	var args struct {
		Agent      string `json:"agent"`
		Task       string `json:"task"`
		CWD        string `json:"cwd"`
		Background bool   `json:"background"`
	}
	if err := decodeArguments(call.Arguments, &args); err != nil {
		return failure(err)
	}
	a, err := LoadAgent(s.agentsDir, args.Agent)
	if err != nil {
		return failure(err)
	}
	req := Request{Agent: a, Task: args.Task, CWD: args.CWD}
	if args.Background {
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
