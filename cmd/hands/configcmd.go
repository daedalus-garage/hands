package main

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/daedalus-garage/hands/internal/config"
)

// cmdConfigInit writes the default config.yaml (§4). It never overwrites:
// an existing file is the operator's, and hands does not second-guess it.
func cmdConfigInit(args []string) error {
	path, err := config.DefaultPath()
	if err != nil {
		return err
	}
	if _, err := os.Stat(path); err == nil {
		return fmt.Errorf("%s already exists — refusing to overwrite it", path)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	if err := os.WriteFile(path, []byte(configTemplate), 0o600); err != nil {
		return err
	}
	fmt.Println("wrote " + path + " — fill in provider.key and provider.model")
	return nil
}

// configTemplate is the documented default (§4), every knob commented.
const configTemplate = `# hands configuration — provider-only; task prompts, roles, and verdict
# policy stay with the caller. Unknown fields are load errors (§4).
provider:
  type: anthropic            # anthropic | openai — required, no silent default
  url: https://api.anthropic.com
  key: ""                    # the wire credential
  model: ""                  # the model name the wire expects
  timeout_ms: 480000         # per-read body idle; unset = unlimited (slow prefills)
  # header_timeout_ms:       # header-phase clock (connect, write, header wait); unset = 300s; explicit 0 = unlimited
  context_tokens: 200000     # sizing knob for window preflight
  max_output_tokens: 16384
  thinking: ""               # on | off | "" (provider default); mapped per wire
  # openai-face thinking knobs — refused at wire build when type is anthropic:
  # reasoning_effort: ""      # low | medium | high | ""; "" = the thinking derivation
  # enable_thinking:          # qwen-stack top-level toggle; unset omits the field
  # chat_template_kwargs: {}  # vLLM extra-body map, merged verbatim

context:
  import: []                 # CLI names whose global context embeds read-only (one surveyed harness today)

run:
  warn_frac: 0.70            # budget warning threshold into the loop (fires on set caps)
  compact_frac: 0.95         # context fraction that compacts before a request; 1.0 = off
`
