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
