package subagent

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/losinggeneration/tau/ai"
	"github.com/losinggeneration/tau/ai/store"
	"github.com/losinggeneration/tau/paths"
	"github.com/losinggeneration/tau/sdk"
)

// Bootstrap configures the plugin process before workers start. The private
// SDK config directory prevents implicit MCP discovery. Credentials, models,
// and user settings still come from the original Tau configuration directory.
// The caller must call cleanup after all workers stop.
func Bootstrap() (agentsDir string, options RuntimeOptions, cleanup func() error, err error) {
	config, err := filepath.Abs(paths.ConfigDir())
	if err != nil {
		return "", nil, nil, fmt.Errorf("resolve Tau config: %w", err)
	}
	settings, err := ai.LoadSettingsFromPath(filepath.Join(config, "settings.json"))
	if err != nil {
		return "", nil, nil, fmt.Errorf("load user settings: %w", err)
	}
	if err := settings.ApplyHTTPProxySettings(); err != nil {
		return "", nil, nil, fmt.Errorf("configure proxy: %w", err)
	}
	private, err := os.MkdirTemp("", "tau-subagent-*")
	if err != nil {
		return "", nil, nil, fmt.Errorf("create private SDK config: %w", err)
	}
	cleanup = func() error {
		if err := os.RemoveAll(private); err != nil {
			return fmt.Errorf("remove private SDK config: %w", err)
		}
		return nil
	}
	if err := os.Setenv("TAU_CONFIG_DIR", private); err != nil {
		return "", nil, nil, fmt.Errorf("configure private SDK directory: %w", errors.Join(err, cleanup()))
	}
	credentials := store.NewFileBackend(filepath.Join(config, "auth.json"), store.Options{RefreshFuncs: store.OAuthProviderRefreshFuncs()})
	options = func(ctx context.Context, cwd string) (sdk.RuntimeOptions, error) {
		settings, err := ai.LoadTrustedSettings(ctx, config, cwd, "", ai.ProjectTrustOptions{Override: new(false)})
		if err != nil {
			return sdk.RuntimeOptions{}, fmt.Errorf("load child settings: %w", err)
		}
		settings.HTTPProxy = "" // Proxy is process-wide and was applied at bootstrap.
		registry, err := ai.LoadModelRegistry(filepath.Join(config, "models.json"))
		if err != nil {
			return sdk.RuntimeOptions{}, fmt.Errorf("load child models: %w", err)
		}
		return sdk.RuntimeOptions{Settings: settings, ContextFilesDir: config, ModelRegistry: registry, CredentialStore: credentials, SessionsDir: filepath.Join(private, "sessions")}, nil
	}
	return filepath.Join(config, "agents"), options, cleanup, nil
}
