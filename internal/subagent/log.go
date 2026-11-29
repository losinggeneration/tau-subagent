package subagent

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/losinggeneration/tau/agent/session"
	"github.com/losinggeneration/tau/ai"
	"github.com/losinggeneration/tau/paths"
)

// Custom entry types. Tau excludes custom entries from model context.
const (
	runEntryType     = "subagent_run"
	outcomeEntryType = "subagent_outcome"
)

// SessionsRoot resolves the sessions directory the way a Tau host does without
// --session-dir, which plugins can't observe.
func SessionsRoot(config string) (string, error) {
	settings, err := ai.LoadSettingsFromPath(filepath.Join(config, "settings.json"))
	if err != nil {
		return "", fmt.Errorf("load user settings: %w", err)
	}
	return paths.Dir("TAU_SESSION_DIR", settings.SessionDir, filepath.Join(config, "sessions")), nil
}

// childLog is a child's native Tau session file. dir is the child runtime's
// sessions directory, beside the parent's session file.
type childLog struct{ id, dir, path string }

// createLog writes the child's session file before the child exists, so setup
// failures and queued cancellations are recorded too. Creating the file here
// also links it to the parent without forking the parent's history.
func createLog(root, parent, runID string, req Request) (*childLog, error) {
	// The parent ID names a directory.
	if parent != filepath.Base(parent) || parent == "." || parent == ".." {
		return nil, errors.New("originating session ID is not a valid file name")
	}
	storage, err := session.NewStorageAt(root)
	if err != nil {
		return nil, fmt.Errorf("open session storage: %w", err)
	}
	parentDir, err := parentSessionDir(root, parent)
	if err != nil {
		return nil, err
	}
	if parentDir == "" { // The parent has no session file.
		parentDir = storage.DirForCWD(req.CWD)
	}
	log := &childLog{dir: filepath.Join(parentDir, parent+".subagents")}
	children, err := session.NewStorageAt(log.dir)
	if err != nil {
		return nil, fmt.Errorf("create child session storage: %w", err)
	}
	header := session.NewHeader(req.CWD, &parent, nil, req.Agent.Name+" "+runID[:8])
	log.id = header.ID

	data, err := json.Marshal(map[string]any{"run_id": runID, "agent": req.Agent.Name, "model": req.Agent.Model,
		"thinking": req.Agent.Thinking, "tools": req.Agent.Tools, "task": req.Task})
	if err != nil {
		return nil, fmt.Errorf("encode run entry: %w", err)
	}
	provider, model, _ := strings.Cut(req.Agent.Model, "/")
	entries := []session.Entry{session.NewCustomEntry(runEntryType, data), session.NewModelChangeEntry(provider, model)}
	if req.Agent.Thinking != "" {
		entries = append(entries, session.NewThinkingLevelChangeEntry(req.Agent.Thinking))
	}
	w, err := children.Create(header)
	if err != nil {
		return nil, fmt.Errorf("create child session log: %w", err)
	}
	log.path = w.Path()
	for _, entry := range entries {
		if err = w.Append(entry); err != nil {
			break
		}
	}
	if err := errors.Join(err, w.Close()); err != nil {
		return nil, fmt.Errorf("write child session log: %w", err)
	}
	return log, nil
}

// parentSessionDir finds the directory holding the parent's session file, or ""
// if there is none. Filenames carry the ID's first eight characters, so only
// candidates are opened. Nothing is cached: users can move or delete sessions.
func parentSessionDir(root, parent string) (string, error) {
	projects, err := os.ReadDir(root)
	if err != nil {
		return "", fmt.Errorf("read sessions directory: %w", err)
	}
	short := parent[:min(len(parent), 8)]
	for _, project := range projects {
		if !project.IsDir() || !strings.HasPrefix(project.Name(), "--") {
			continue
		}
		dir := filepath.Join(root, project.Name())
		files, err := os.ReadDir(dir)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return "", fmt.Errorf("read sessions directory: %w", err)
		}
		for _, file := range files {
			if !strings.Contains(file.Name(), short) || !strings.HasSuffix(file.Name(), ".jsonl") {
				continue
			}
			// Unreadable files can't be the live parent.
			if header, err := session.ReadHeader(filepath.Join(dir, file.Name())); err == nil && header.ID == parent {
				return dir, nil
			}
		}
	}
	return "", nil
}

// finish records how the run ended. A log the user removed stays removed.
func (l *childLog) finish(run Run, cause error) error {
	reader, err := session.ReadFile(l.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read child session log: %w", err)
	}
	outcome := map[string]any{"run_id": run.ID, "state": run.State}
	if cause != nil {
		outcome["error"] = cause.Error()
	}
	if run.Result.Quota != nil {
		outcome["quota"] = run.Result.Quota
	}
	data, err := json.Marshal(outcome)
	if err != nil {
		return fmt.Errorf("encode outcome entry: %w", err)
	}
	entry := session.NewCustomEntry(outcomeEntryType, data)
	if position := reader.CurrentPosition(); position != "" {
		entry.ParentID = &position
	}
	w, err := session.NewWriter(l.path)
	if err != nil {
		return fmt.Errorf("open child session log: %w", err)
	}
	if err := errors.Join(w.Append(entry), w.Close()); err != nil {
		return fmt.Errorf("write child session log: %w", err)
	}
	return nil
}
