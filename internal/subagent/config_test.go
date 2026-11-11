package subagent

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/losinggeneration/tau/ai"
	"github.com/losinggeneration/tau/ai/store"
	"github.com/losinggeneration/tau/paths"
	"github.com/losinggeneration/tau/sdk"
)

func TestBootstrapExcludesImplicitResources(t *testing.T) {
	config := t.TempDir()
	t.Setenv("TAU_CONFIG_DIR", config)
	for name, data := range map[string]string{
		"settings.json": `{"defaultModel":"user-model","httpProxy":""}`,
		"mcp.json":      `{"mcpServers":{"forbidden":{"command":"must-not-launch"}}}`,
		"models.json":   `{"providers":{}}`,
	} {
		if err := os.WriteFile(filepath.Join(config, name), []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	agents, options, cleanup, err := Bootstrap()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cleanup(); err != nil {
			t.Error(err)
		}
	})
	if agents != filepath.Join(config, "agents") || paths.ConfigDir() == config {
		t.Fatal("user configuration not separated from SDK discovery")
	}
	if _, err := os.Stat(filepath.Join(paths.ConfigDir(), "mcp.json")); !os.IsNotExist(err) {
		t.Fatal("MCP configuration leaked")
	}
	cwd := t.TempDir()
	if err := os.Mkdir(filepath.Join(cwd, ".tau"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cwd, ".tau", "settings.json"), []byte(`{"defaultModel":"project-model"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	opts, err := options(context.Background(), cwd)
	if err != nil {
		t.Fatal(err)
	}
	if opts.Settings.DefaultModel != "user-model" || opts.Settings.ProjectResourcesTrustedAt(cwd) || opts.Settings.HTTPProxy != "" {
		t.Fatal("project settings affected child")
	}
	if opts.CredentialStore == nil || opts.ModelRegistry == nil {
		t.Fatal("missing configured provider resources")
	}
}

func TestRunnerRejectsProcessProxy(t *testing.T) {
	r, err := NewRunner(func(context.Context, string) (sdk.RuntimeOptions, error) {
		return sdk.RuntimeOptions{Settings: &ai.Settings{HTTPProxy: "http://proxy.example:8080"}}, nil
	}, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Run(deadline(t), fixtureRequest(t), nil); err == nil {
		t.Fatal("per-child process environment mutation allowed")
	}
	if err := r.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// Redirect only the OAuth HTTP endpoint; keep Bootstrap's actual refresh adapter,
// shared file store, provider token parser and runtime credential resolution.
func TestBootstrapRefreshesExpiredOAuthForConcurrentChildren(t *testing.T) {
	config := t.TempDir()
	t.Setenv("TAU_CONFIG_DIR", config)
	token := "header." + base64.RawURLEncoding.EncodeToString([]byte(`{"https://api.openai.com/auth":{"chatgpt_account_id":"fixture-account"}}`)) + ".signature"
	var refreshes atomic.Int32
	tokens := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Error(err)
			return
		}
		if r.Form.Get("grant_type") != "refresh_token" || r.Form.Get("refresh_token") != "fixture-refresh" {
			t.Error("wrong refresh request")
		}
		refreshes.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(map[string]any{"access_token": token, "refresh_token": "fixture-rotated", "expires_in": 3600}); err != nil {
			t.Error(err)
		}
	}))
	defer tokens.Close()
	oldTransport := http.DefaultTransport
	http.DefaultTransport = oauthRedirectTransport{base: oldTransport, target: tokens.URL}
	t.Cleanup(func() { http.DefaultTransport = oldTransport })
	credentials := store.NewFileBackend(filepath.Join(config, "auth.json"), store.Options{})
	if err := credentials.Set(t.Context(), "openai-codex", ai.NewOAuthCredential("fixture-expired", "fixture-refresh", time.Now().Add(-time.Hour), "")); err != nil {
		t.Fatal(err)
	}
	p := &provider{api: "subagent-oauth-refresh", stream: func(_ context.Context, _ *ai.Model, _ *ai.Context, options ai.SimpleStreamOptions) (*ai.AssistantMessage, error) {
		if options.APIKey != token {
			return nil, errors.New("refreshed token not supplied to provider")
		}
		return textMessage("refreshed"), nil
	}}
	ai.Register(p.api, p)
	defer ai.Unregister(p.api)
	data, err := json.Marshal(ai.ModelRegistryFile{Providers: map[string]ai.ModelRegistryProvider{"openai-codex": {API: p.api, Models: []ai.ModelRegistryModel{{ID: "worker", ContextWindow: 128000}}}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(config, "models.json"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	_, options, cleanup, err := Bootstrap()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := cleanup(); err != nil {
			t.Error(err)
		}
	}()
	runner, err := NewRunner(options, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := runner.Close(t.Context()); err != nil {
			t.Error(err)
		}
	}()
	ctx := deadline(t)
	outcomes := make(chan error, 2)
	req := fixtureRequest(t)
	req.Agent.Model = "openai-codex/worker"
	for range 2 {
		go func() {
			result, err := runner.Run(ctx, req, nil)
			if err == nil && result.Output != "refreshed" {
				err = errors.New("missing refreshed response")
			}
			outcomes <- err
		}()
	}
	for range 2 {
		select {
		case err := <-outcomes:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal("refresh did not settle")
		}
	}
	if refreshes.Load() != 1 {
		t.Fatalf("expected one shared refresh, got %d", refreshes.Load())
	}
	saved, err := store.NewFileBackend(filepath.Join(config, "auth.json"), store.Options{}).Get(ctx, "openai-codex")
	if err != nil {
		t.Fatal(err)
	}
	if saved.AccessToken != token || saved.RefreshToken != "fixture-rotated" {
		t.Fatal("refreshed credentials weren't persisted")
	}
}

type oauthRedirectTransport struct {
	base   http.RoundTripper
	target string
}

func (t oauthRedirectTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	if request.URL.Host != "auth.openai.com" || request.URL.Path != "/oauth/token" {
		return nil, errors.New("unexpected network request in refresh fixture")
	}
	target, err := url.Parse(t.target)
	if err != nil {
		return nil, err
	}
	clone := request.Clone(request.Context())
	clone.URL = target
	clone.Host = target.Host
	return t.base.RoundTrip(clone)
}
