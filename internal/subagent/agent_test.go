package subagent

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const validAgent = "---\nname: researcher\ndescription: Read source files\nmodel: probe/researcher\nthinking: low\ntools: [read, ls]\n---\nRead carefully.\n"

func TestAgentDefinitions(t *testing.T) {
	a, err := ParseAgent([]byte(validAgent))
	if err != nil {
		t.Fatal(err)
	}
	if a.Prompt != "Read carefully." || a.Model != "probe/researcher" || a.Tools[0] != "read" {
		t.Fatalf("unexpected agent: %+v", a)
	}
	for _, test := range []struct{ name, data string }{
		{"missing-frontmatter", "Read carefully."},
		{"empty-tools", strings.Replace(validAgent, "[read, ls]", "[]", 1)},
		{"unknown-tool", strings.Replace(validAgent, "[read, ls]", "[read, subagent]", 1)},
		{"modifiers", strings.Replace(validAgent, "[read, ls]", "[+read]", 1)},
		{"wildcard", strings.Replace(validAgent, "[read, ls]", "['*']", 1)},
		{"missing-model", strings.Replace(validAgent, "model: probe/researcher\n", "", 1)},
		{"unknown-field", strings.Replace(validAgent, "thinking: low", "recursion: true", 1)},
		{"bad-thinking", strings.Replace(validAgent, "thinking: low", "thinking: absurd", 1)},
		{"empty-prompt", strings.Replace(validAgent, "Read carefully.", "", 1)},
		{"duplicate-field", strings.Replace(validAgent, "thinking: low", "thinking: low\nthinking: high", 1)},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := ParseAgent([]byte(test.data)); err == nil {
				t.Fatal("invalid definition accepted")
			}
		})
	}
	waiting, err := ParseAgent([]byte(strings.Replace(validAgent, "thinking: low", "wait_for_quota: true", 1)))
	if err != nil || !waiting.WaitForQuota {
		t.Fatalf("explicit quota waiting not accepted: %+v %v", waiting, err)
	}
	if a.WaitForQuota {
		t.Fatal("quota waiting enabled by default")
	}
	if _, err := ParseAgent([]byte(strings.Replace(validAgent, "thinking: low", "wait_for_quota: later", 1))); err == nil {
		t.Fatal("invalid quota wait policy accepted")
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "researcher.md"), []byte(validAgent), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadAgent(dir, "researcher"); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"../researcher", "/researcher", "missing"} {
		if _, err := LoadAgent(dir, name); err == nil {
			t.Fatalf("accepted %q", name)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "other.md"), []byte(validAgent), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadAgent(dir, "other"); err == nil {
		t.Fatal("mismatched name accepted")
	}
}

func TestAgentCatalog(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "agents")
	agents, err := discoverAgents(dir)
	if err != nil || len(agents) != 0 {
		t.Fatalf("missing directory isn't an empty catalog: %+v %v", agents, err)
	}
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "notes.txt"), []byte("not an agent"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "nested.md"), 0o700); err != nil {
		t.Fatal(err)
	}
	agents, err = discoverAgents(dir)
	if err != nil || len(agents) != 0 {
		t.Fatalf("catalog included non-definitions: %+v %v", agents, err)
	}
	if err := os.WriteFile(filepath.Join(dir, "bad.md"), []byte("broken"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := discoverAgents(dir); err == nil {
		t.Fatal("invalid configured agent silently omitted")
	}
	if _, err := LoadAgent(dir, "general"); err == nil || !strings.Contains(err.Error(), "bad") {
		t.Fatalf("unknown-agent recovery hides invalid definition: %v", err)
	}
}

func TestAlternativeModelsValidation(t *testing.T) {
	for _, field := range []string{"alternative_models: [unqualified]", "alternative_models: ['/model']", "alternative_models: ['provider/']", "alternative_models: ['provider/model with spaces']", "alternative_models: [p/1,p/2,p/3,p/4,p/5,p/6,p/7,p/8,p/9]", "alternative_models: ['p/" + strings.Repeat("x", 256) + "']"} {
		if _, err := ParseAgent([]byte(strings.Replace(validAgent, "thinking: low", field, 1))); err == nil {
			t.Fatalf("invalid alternatives accepted: %s", field)
		}
	}
}

func TestBundledReadOnlyAgentProfiles(t *testing.T) {
	dir := filepath.Join("..", "..", "examples", "agents")
	for _, name := range []string{"planner", "reviewer", "general"} {
		t.Run(name, func(t *testing.T) {
			a, err := LoadAgent(dir, name)
			if err != nil {
				t.Fatal(err)
			}
			if a.Name != name || a.Description == "" || a.Model != "zai/glm-5.3-flash" || len(a.AlternativeModels) != 3 {
				t.Fatalf("incomplete profile: %+v", a)
			}
			if strings.Join(a.Tools, ",") != "read,grep,find,ls" {
				t.Fatalf("profile exposes unexpected capabilities: %v", a.Tools)
			}
			if !strings.Contains(a.Prompt, "global and project instructions") {
				t.Fatal("profile omits instruction hierarchy")
			}
		})
	}
	regs, err := NewServer(nil, dir, nil).ListRegistrations(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tool := range regs.Tools {
		if tool.Name == "subagent_run" {
			continue
		}
		for _, name := range []string{"planner", "reviewer", "general"} {
			if !strings.Contains(tool.Parameters["properties"], name) {
				t.Fatalf("%s doesn't advertise %s", tool.Name, name)
			}
		}
	}
}

func TestBundledCoderProfile(t *testing.T) {
	dir := filepath.Join("..", "..", "examples", "agents")
	a, err := LoadAgent(dir, "coder")
	if err != nil {
		t.Fatal(err)
	}
	if a.Model != "claude-agent/claude-opus-5-5" || strings.Join(a.AlternativeModels, ",") != "openai-codex/gpt-6.1-sol" {
		t.Fatalf("unexpected coding models: %+v", a)
	}
	if strings.Join(a.Tools, ",") != "read,grep,find,ls,write,edit" {
		t.Fatalf("unexpected coder capabilities: %v", a.Tools)
	}
	for _, required := range []string{"global and project instructions", "not run", "preserve unrelated work"} {
		if !strings.Contains(a.Prompt, required) {
			t.Fatalf("coder prompt missing %q", required)
		}
	}
	regs, err := NewServer(nil, dir, nil).ListRegistrations(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tool := range regs.Tools {
		if tool.Name == "subagent_run" {
			continue
		}
		if !strings.Contains(tool.Parameters["properties"], "coder") {
			t.Fatalf("%s doesn't advertise coder", tool.Name)
		}
	}
}
