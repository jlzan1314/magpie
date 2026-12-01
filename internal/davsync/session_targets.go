package davsync

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/yetone/magpie/internal/agent"
	"github.com/yetone/magpie/internal/proc"
	"github.com/yetone/magpie/internal/sessions"
)

// enforceInstalledTargets gates writes and background auto-imports to targets
// installed on this computer. Tests isolated under testenv stage an empty HOME
// without fake agent binaries, so they opt in explicitly when testing install
// filtering while InstalledBatchTargets itself always evaluates the real
// sandboxed detection logic.
var enforceInstalledTargets = func() bool { return !proc.Isolated() }

// batchTargetInstalledHook lets tests override target install checks cleanly.
var batchTargetInstalledHook func(string) bool

// InstalledBatchTargets reports whether each native session import target is
// installed on this computer.
func InstalledBatchTargets() map[string]bool {
	targets := sessions.BatchImportTargets()
	out := make(map[string]bool, len(targets))
	var localAgents map[string]*agent.Agent
	if batchTargetInstalledHook == nil {
		localAgents = map[string]*agent.Agent{}
		for _, a := range agent.All() {
			if a.WSL == "" {
				localAgents[a.ID] = a
			}
		}
	}
	for _, id := range targets {
		if batchTargetInstalledHook != nil {
			out[id] = batchTargetInstalledHook(id)
			continue
		}
		out[id] = detectBatchTargetInstalled(id, localAgents)
	}
	return out
}

// BatchTargetInstalled reports whether target id is installed on this computer.
func BatchTargetInstalled(id string) bool {
	if batchTargetInstalledHook != nil {
		return batchTargetInstalledHook(id)
	}
	localAgents := map[string]*agent.Agent{}
	for _, a := range agent.All() {
		if a.WSL == "" && a.ID == id {
			localAgents[a.ID] = a
			break
		}
	}
	return detectBatchTargetInstalled(id, localAgents)
}

func detectBatchTargetInstalled(id string, localAgents map[string]*agent.Agent) bool {
	switch id {
	case "claude", "codex":
		a := localAgents[id]
		return a != nil && (a.HasApp() || (a.Detected() && !a.CLIMissing()))
	case "antigravity":
		if a := localAgents[id]; a != nil && (a.Detected() || a.HasApp()) {
			return true
		}
		if _, err := proc.Look("antigravity"); err == nil {
			return true
		}
		dir := sessions.AntigravityAppDir()
		return batchFileExists(filepath.Join(dir, "conversation_summaries.db")) ||
			batchFileExists(filepath.Join(dir, "agyhub_summaries_proto.pb")) ||
			batchDirExists(filepath.Join(dir, "conversations"))
	case "orca":
		if (&agent.Agent{ID: "orca"}).HasApp() {
			return true
		}
		if _, err := proc.Look("orca"); err == nil {
			return true
		}
		if proc.FindTool("orca") != "" {
			return true
		}
		dir := sessions.OrcaDir()
		if dir == "" {
			return false
		}
		return batchFileExists(filepath.Join(dir, "agent-session-domain.db")) ||
			batchFileExists(filepath.Join(dir, "profile-state.db")) ||
			batchFileExists(filepath.Join(dir, "orca-runtime.json"))
	default:
		return false
	}
}

func filterInstalledBatchTargets(targets []string) []string {
	if !enforceInstalledTargets() {
		return targets
	}
	installed := InstalledBatchTargets()
	out := make([]string, 0, len(targets))
	for _, id := range targets {
		if installed[id] {
			out = append(out, id)
		}
	}
	return out
}

func checkInstalledBatchTargets(targets []string) error {
	if !enforceInstalledTargets() {
		return nil
	}
	installed := InstalledBatchTargets()
	for _, id := range targets {
		if !installed[id] {
			return fmt.Errorf("%s is not installed on this computer", id)
		}
	}
	return nil
}

func batchFileExists(path string) bool {
	if path == "" {
		return false
	}
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}

func batchDirExists(path string) bool {
	if path == "" {
		return false
	}
	info, err := os.Stat(path)
	return err == nil && info.IsDir()
}
