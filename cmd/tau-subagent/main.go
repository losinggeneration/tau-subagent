package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/go-plugin"
	"github.com/losinggeneration/tau-subagent/internal/subagent"
	"github.com/losinggeneration/tau/agent/plugins/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type nativePlugin struct {
	plugin.NetRPCUnsupportedPlugin
	server *subagent.Server
}

func (p *nativePlugin) GRPCServer(_ *plugin.GRPCBroker, server *grpc.Server) error {
	proto.RegisterPluginServer(server, p.server)
	return nil
}

func (*nativePlugin) GRPCClient(context.Context, *plugin.GRPCBroker, *grpc.ClientConn) (any, error) {
	return nil, errors.New("tau-subagent only serves plugin RPCs")
}

func run() (err error) {
	agentsDir, options, cleanup, err := subagent.Bootstrap()
	if err != nil {
		return err
	}
	runner, err := subagent.NewRunner(options, 2)
	if err != nil {
		return errors.Join(err, cleanup())
	}
	pidNamespace, err := subagent.PIDNamespace()
	if err != nil {
		return errors.Join(err, cleanup())
	}
	runs, err := subagent.NewRuns(runner, subagent.MetadataPath(filepath.Dir(agentsDir), pidNamespace, os.Getppid()))
	if err != nil {
		return errors.Join(err, cleanup())
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		closeErr := runs.Close(ctx)
		err = errors.Join(err, closeErr)
		if closeErr == nil {
			err = errors.Join(err, cleanup())
		}
	}()
	sessions, err := subagent.SessionsRoot(filepath.Dir(agentsDir))
	if err != nil {
		return err
	}
	runs.SetSessionLogs(sessions)
	var conn *grpc.ClientConn
	var progress func(context.Context, string, string) error
	if socket := os.Getenv("TAU_HOST_SOCKET"); socket != "" {
		conn, err = grpc.NewClient("unix://"+socket, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return fmt.Errorf("connect host: %w", err)
		}
		defer func() { err = errors.Join(err, conn.Close()) }()
		host := proto.NewHostClient(conn)
		identity := os.Getenv("TAU_PLUGIN_NAME")
		statusCtx, stopStatus := context.WithCancel(context.Background())
		statusDone := make(chan error, 2)
		go func() {
			statusDone <- runs.ReportStatus(statusCtx, func(ctx context.Context, message string) error {
				ctx = metadata.AppendToOutgoingContext(ctx, "tau-plugin-name", identity)
				_, err := host.UISetStatus(ctx, &proto.UISetStatusRequest{Key: "tau-subagent", Message: message})
				return err
			})
		}()
		go func() {
			statusDone <- runs.ReportPendingTurn(statusCtx, func(ctx context.Context, session, reason string) error {
				ctx = metadata.AppendToOutgoingContext(ctx, "tau-plugin-name", identity)
				_, err := host.SessionSetPendingTurn(ctx, &proto.SessionSetPendingTurnRequest{SessionId: session, Key: "completions", Reason: reason})
				if status.Code(err) == codes.Unimplemented {
					return nil // An older Tau shows the parent as awaiting the user.
				}
				return err
			})
		}()
		defer func() {
			stopStatus()
			for range cap(statusDone) {
				if statusErr := <-statusDone; statusErr != nil {
					log.Printf("subagent status delivery: %v", statusErr)
				}
			}
		}()

		runs.SetCompletionSender(func(ctx context.Context, run subagent.Run) error {
			response, err := json.Marshal(run)
			if err != nil {
				return fmt.Errorf("encode completion result: %w", err)
			}
			message, err := json.Marshal(map[string]any{"customType": "subagent_completion", "content": "Subagent completion: " + string(response), "display": true, "details": map[string]string{"run_id": run.ID}})
			if err != nil {
				return fmt.Errorf("encode completion message: %w", err)
			}
			ctx = metadata.AppendToOutgoingContext(ctx, "tau-plugin-name", identity)
			delivered, err := host.SessionSendCustomMessageToSession(ctx, &proto.SessionSendCustomMessageRequest{SessionId: run.Parent, MessageJson: string(message), TriggerTurn: new(true), DeliverAs: "steer"})
			if err != nil {
				return fmt.Errorf("deliver completion: %w", err)
			}
			if !delivered.Ok {
				return errors.New("host rejected completion")
			}
			return nil
		})
		progress = func(ctx context.Context, callID, line string) error {
			ctx = metadata.AppendToOutgoingContext(ctx, "tau-plugin-name", identity)
			_, err := host.ToolProgress(ctx, &proto.ToolProgressEvent{ToolCallId: callID, Content: line})
			return err
		}
	}
	server := subagent.NewServer(runs, agentsDir, progress)
	signals, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	finished := make(chan struct{})
	joined := make(chan error, 1)
	grpcReady := make(chan *grpc.Server, 1)
	go func() {
		var shutdownErr error
		defer func() { joined <- shutdownErr }()
		select {
		case <-signals.Done():
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			shutdownErr = runs.Close(ctx)
			select {
			case server := <-grpcReady:
				server.Stop()
			case <-finished:
			}
		case <-finished:
		}
	}()
	plugin.Serve(&plugin.ServeConfig{
		HandshakeConfig: plugin.HandshakeConfig{ProtocolVersion: 1, MagicCookieKey: "TAU_PLUGIN_API_VERSION", MagicCookieValue: "1"},
		Plugins:         map[string]plugin.Plugin{"tau": &nativePlugin{server: server}},
		GRPCServer: func(options []grpc.ServerOption) *grpc.Server {
			server := grpc.NewServer(options...)
			grpcReady <- server
			return server
		},
		Logger: hclog.New(&hclog.LoggerOptions{Name: "tau-subagent", Output: os.Stderr, Level: hclog.Warn}),
	})
	close(finished)
	err = errors.Join(err, <-joined)
	return err
}

func main() {
	if err := run(); err != nil {
		log.Print(err)
		os.Exit(1)
	}
}
