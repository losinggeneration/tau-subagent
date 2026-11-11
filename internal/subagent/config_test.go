package subagent

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/losinggeneration/tau/ai"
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
