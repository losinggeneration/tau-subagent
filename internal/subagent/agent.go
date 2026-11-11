// Package subagent runs Tau SDK sessions as delegated children of a parent session.
package subagent

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/losinggeneration/tau/agent"
	"github.com/losinggeneration/tau/ai"
	"gopkg.in/yaml.v3"
)

// Agent is a child configuration loaded from a Markdown file. Frontmatter holds
// the configuration and the body is the system prompt.
type Agent struct {
	AlternativeModels []string `yaml:"alternative_models"`
	WaitForQuota      bool     `yaml:"wait_for_quota"`
	Name              string   `yaml:"name"`
	Description       string   `yaml:"description"`
	Model             string   `yaml:"model"`
	Thinking          string   `yaml:"thinking"`
	Tools             []string `yaml:"tools"`
	Prompt            string   `yaml:"-"`
}

var errUnknownAgent = errors.New("unknown agent")

var agentName = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]*$`)

// LoadAgent reads dir/<name>.md. The name can't contain a path.
func LoadAgent(dir, name string) (Agent, error) {
	a, err := loadAgent(dir, name)
	if errors.Is(err, errUnknownAgent) {
		agents, listErr := discoverAgents(dir)
		if listErr != nil {
			return Agent{}, errors.Join(err, listErr)
		}
		names := make([]string, len(agents))
		for i, a := range agents {
			names[i] = a.Name
		}
		available := strings.Join(names, ", ")
		if available == "" {
			available = "none configured"
		}
		return Agent{}, fmt.Errorf("%w; available agents: %s", err, available)
	}
	return a, err
}

// discoverAgents reads the same validated user definitions used for execution.
// A missing directory is an empty catalog; malformed definitions are explicit.
func discoverAgents(dir string) ([]Agent, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("list agents: %w", err)
	}
	var agents []Agent
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".md") {
			continue
		}
		a, err := loadAgent(dir, strings.TrimSuffix(entry.Name(), ".md"))
		if err != nil {
			return nil, err
		}
		agents = append(agents, a)
	}
	return agents, nil
}

func loadAgent(dir, name string) (Agent, error) {
	if !agentName.MatchString(name) {
		return Agent{}, fmt.Errorf("invalid agent name %q", name)
	}
	data, err := os.ReadFile(filepath.Join(dir, name+".md"))
	if errors.Is(err, os.ErrNotExist) {
		return Agent{}, fmt.Errorf("%w %q", errUnknownAgent, name)
	}
	if err != nil {
		return Agent{}, fmt.Errorf("read agent %q: %w", name, err)
	}
	a, err := ParseAgent(data)
	if err != nil {
		return Agent{}, fmt.Errorf("agent %q: %w", name, err)
	}
	if a.Name == "" {
		a.Name = name
	}
	if a.Name != name {
		return Agent{}, fmt.Errorf("agent %q declares name %q", name, a.Name)
	}
	return a, nil
}

// ParseAgent parses and validates an agent definition.
func ParseAgent(data []byte) (Agent, error) {
	data = bytes.ReplaceAll(data, []byte("\r\n"), []byte("\n"))
	rest, ok := bytes.CutPrefix(data, []byte("---\n"))
	if !ok {
		return Agent{}, errors.New("missing frontmatter")
	}
	front, body, ok := bytes.Cut(rest, []byte("\n---\n"))
	if !ok {
		front, ok = bytes.CutSuffix(rest, []byte("\n---"))
		if !ok {
			return Agent{}, errors.New("unterminated frontmatter")
		}
	}

	var a Agent
	decoder := yaml.NewDecoder(bytes.NewReader(front))
	decoder.KnownFields(true)
	if err := decoder.Decode(&a); err != nil {
		return Agent{}, fmt.Errorf("parse frontmatter: %w", err)
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return Agent{}, errors.New("frontmatter must contain one YAML document")
	}
	a.Prompt = strings.TrimSpace(string(body))
	if err := a.validate(); err != nil {
		return Agent{}, err
	}
	return a, nil
}

func (a Agent) validate() error {
	if a.Name != "" && !agentName.MatchString(a.Name) {
		return fmt.Errorf("invalid agent name %q", a.Name)
	}
	if strings.TrimSpace(a.Model) == "" {
		return errors.New("model is required")
	}
	if len(a.AlternativeModels) > 8 {
		return errors.New("alternative_models must contain at most 8 identifiers")
	}
	for _, model := range a.AlternativeModels {
		if len(model) > 256 || !qualifiedModel(model) {
			return fmt.Errorf("invalid alternative model %q: require provider/model (at most 256 bytes)", model)
		}
	}
	if a.Prompt == "" {
		return errors.New("empty prompt")
	}
	if a.Thinking != "" && !ai.IsValidThinkingLevel(a.Thinking) {
		return fmt.Errorf("unknown thinking level %q", a.Thinking)
	}
	// The SDK treats an empty allowlist as "no filter", so it can't mean "no tools".
	if len(a.Tools) == 0 {
		return errors.New("tools must name at least one tool")
	}
	builtins := agent.BuiltInTools()
	for _, name := range a.Tools {
		if !slices.ContainsFunc(builtins, func(tool agent.Tool) bool { return tool.Name == name }) {
			return fmt.Errorf("unknown tool %q", name)
		}
	}
	return nil
}

func qualifiedModel(model string) bool {
	provider, id, ok := strings.Cut(model, "/")
	return ok && provider != "" && id != "" && !strings.ContainsAny(model, " \t\r\n")
}
