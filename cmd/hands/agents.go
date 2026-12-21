package main

// The CLI's subagent surface (spec 002, §6 step 6): the roster a round
// offers through the task tool is the compiled-in scout plus the user's
// markdown roster. The markdown loader is consumer code living here at the
// composition root; the subagents core stays Go-API-only — no file
// discovery, no config schema, no trust surface below cmd/.

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/daedalus-garage/hands/internal/subagents"
)

// scoutName is the built-in recon agent's name: a user file claiming it
// collides, and the load error names both sources.
const scoutName = "scout"

// agentsDir is the user-level roster directory: one markdown file per
// agent — frontmatter, then the agent's system prompt as the body. User
// level only: no project layer, no override rules, no trust surface.
func agentsDir() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".config", "hands", "agents"), nil
}

// builtInAgents is the compiled roster: one read-only recon scout, scoped
// to the read-side tools, on the parent's model (no override). It ships
// before file definitions load, so a fresh install always has a working
// roster.
func builtInAgents() []subagents.Definition {
	return []subagents.Definition{{
		Name:        scoutName,
		Description: "Read-only recon over the worktree: map the layout, find code by name or content, and report what is where — it cannot change anything.",
		Tools:       []string{"list", "read", "grep", "glob"},
	}}
}

// loadAgents loads every agent markdown file as a definition. The
// frontmatter is strict — exactly name, description, tools, model, like
// the config load's closed field set: an unknown key, a missing name or
// description, an empty body, two files claiming one name, or a file
// claiming the built-in scout's name is a load error naming the offending
// file(s). An absent directory loads as an empty roster.
func loadAgents() ([]subagents.Definition, error) {
	dir, err := agentsDir()
	if err != nil {
		return nil, err
	}
	files, err := agentFiles(dir)
	if err != nil {
		return nil, err
	}
	defs := make([]subagents.Definition, 0, len(files))
	seen := map[string]string{} // name → the file that claimed it first
	for _, name := range files {
		path := filepath.Join(dir, name)
		def, err := parseAgentFile(path)
		if err != nil {
			return nil, err
		}
		if err := claimName(seen, path, def.Name); err != nil {
			return nil, err
		}
		defs = append(defs, def)
	}
	return defs, nil
}

// agentFiles lists the directory's markdown files, sorted: the roster is
// one file per agent, and the sort pins the load and collision order. An
// absent directory loads as an empty roster.
func agentFiles(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var files []string
	for _, e := range entries {
		if e.Type().IsRegular() && strings.HasSuffix(e.Name(), ".md") {
			files = append(files, e.Name())
		}
	}
	sort.Strings(files)
	return files, nil
}

// claimName books one parsed agent's name against the files seen so far:
// a file claiming the built-in scout's name collides with the compiled
// roster, two files claiming one name collide with each other.
func claimName(seen map[string]string, path, name string) error {
	if name == scoutName {
		return fmt.Errorf("%s: agent %q collides with the built-in scout — rename one of the two sources", path, name)
	}
	if prev, dup := seen[name]; dup {
		return fmt.Errorf("%s: agent %q is defined twice — also in %s", path, name, prev)
	}
	seen[name] = path
	return nil
}

// agentFile is the strict frontmatter of one agent file: the fields are
// closed, so yaml's strict decode turns any other key into a load error.
type agentFile struct {
	Name        string `yaml:"name"`
	Description string `yaml:"description"`
	Tools       string `yaml:"tools"` // comma-separated allowlist; absent = the full standard set
	Model       string `yaml:"model"` // absent = the parent's model
}

// parseAgentFile reads one markdown agent file into a definition: the
// --- delimited frontmatter is the metadata, the trimmed body the agent's
// system prompt.
func parseAgentFile(path string) (subagents.Definition, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return subagents.Definition{}, err
	}
	front, body, ok := cutFrontmatter(string(raw))
	if !ok {
		return subagents.Definition{}, fmt.Errorf("%s: an agent file opens with a --- frontmatter block and closes it before the prompt body", path)
	}
	var af agentFile
	dec := yaml.NewDecoder(strings.NewReader(front))
	dec.KnownFields(true)
	if err := dec.Decode(&af); err != nil && !errors.Is(err, io.EOF) {
		return subagents.Definition{}, fmt.Errorf("%s: %w", path, err)
	}
	if strings.TrimSpace(af.Name) == "" {
		return subagents.Definition{}, fmt.Errorf("%s: the frontmatter needs a name", path)
	}
	if strings.TrimSpace(af.Description) == "" {
		return subagents.Definition{}, fmt.Errorf("%s: the frontmatter needs a description — it is the line the parent model sees when choosing an agent", path)
	}
	if body == "" {
		return subagents.Definition{}, fmt.Errorf("%s: the body is the agent's prompt and cannot be empty", path)
	}
	return subagents.Definition{
		Name:        af.Name,
		Description: af.Description,
		Prompt:      body,
		Tools:       splitTools(af.Tools),
		Model:       af.Model,
	}, nil
}

// cutFrontmatter splits the --- delimited frontmatter off the body: front
// is the YAML between the markers, body the trimmed remainder. ok is false
// unless the file opens and closes the block.
func cutFrontmatter(s string) (front, body string, ok bool) {
	lines := strings.Split(s, "\n")
	if strings.TrimRight(lines[0], "\r") != "---" {
		return "", "", false
	}
	for i := 1; i < len(lines); i++ {
		if strings.TrimRight(lines[i], "\r") == "---" {
			return strings.Join(lines[1:i], "\n"),
				strings.TrimSpace(strings.Join(lines[i+1:], "\n")),
				true
		}
	}
	return "", "", false
}

// splitTools folds the comma-separated allowlist into the definition's
// tool names; absent or empty means the full standard set (nil).
func splitTools(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
