package subagent

import (
	"context"

	"github.com/losinggeneration/tau/agent/artifacts"
)

// An explicit loader prevents the SDK's fallback to a global artifact loader.
type emptyArtifacts struct{}

func (emptyArtifacts) SkillRegistry() *artifacts.SkillRegistry   { return nil }
func (emptyArtifacts) PromptRegistry() *artifacts.PromptRegistry { return nil }
func (emptyArtifacts) ThemeRegistry() *artifacts.ThemeRegistry   { return nil }
func (emptyArtifacts) Reload(context.Context) error              { return nil }
