package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"github.com/daedalus-garage/hands/internal/config"
	hctx "github.com/daedalus-garage/hands/internal/context"
	"github.com/daedalus-garage/hands/internal/loop"
	"github.com/daedalus-garage/hands/internal/provider"
	"github.com/daedalus-garage/hands/internal/session"
	"github.com/daedalus-garage/hands/internal/subagents"
	"github.com/daedalus-garage/hands/internal/tools"
	"github.com/daedalus-garage/hands/protocol"
)

// cmdRound runs one round (verb `round`, or `resume <uuid-or-alias>` when
// session is set): worktree from the process cwd (§2.3), prompt by the remaining
// words, -f, or piped stdin, config from the fixed path, events through
// the viewer (D9). The loop is the same one module consumers call
// in-process.
func cmdRound(args []string, resume string) error {
	// The round survives its caller by default: the Go runtime would
	// otherwise kill the process on SIGPIPE to fd 1/2 mid-round the
	// moment the caller's pipe closed, losing the work since the last
	// persisted message. Ignored, the viewer's best-effort writes turn
	// the dead pipe into swallowed EPIPE and the round runs to its own
	// terminal, landing in the store.
	signal.Ignore(syscall.SIGPIPE)
	prompt, format, overrides, err := parseRound(args)
	if err != nil {
		return err
	}
	// Death is opt-in and kernel-armed, before any setup: the parent's
	// death must kill this process, not merely the pipe to it.
	if err := optInDeath(overrides.dieWithCaller); err != nil {
		return err
	}
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	if err := applyOverrides(&cfg.Provider, overrides); err != nil {
		return err
	}
	// The compaction override is a run knob, not a provider knob, so it
	// lands on cfg.Run here: set means override the config file, unset (0)
	// leaves it — 1.0 rides through as the off state.
	if overrides.compactFrac != 0 {
		cfg.Run.CompactFrac = overrides.compactFrac
	}
	p, store, err := wireRound(cfg)
	if err != nil {
		return err
	}
	defer store.Close()
	worktree, err := os.Getwd()
	if err != nil {
		return err
	}
	// The session token resolves uuid-first, then alias, at the entry
	// point — every token-accepting path goes through Resolve. On resume,
	// -a names the existing session instead.
	resume, err = resolveResume(store, resume, overrides.alias)
	if err != nil {
		return err
	}
	set, err := tools.New(worktree, cliDelivery(), hctx.SkillsDirs(worktree)...)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	req := protocol.Request{
		RoundID:       session.NewUUID(),
		Session:       resume,
		Worktree:      worktree,
		Prompt:        prompt,
		Delivery:      cliDelivery(),
		SkipToolCheck: overrides.skipToolCheck,
	}
	knobs := loop.Knobs{
		WarnFrac:     cfg.Run.WarnFrac,
		CompactFrac:  cfg.Run.CompactFrac,
		Imports:      cfg.Context.Import,
		SessionAlias: overrides.alias,
	}
	extra, err := subagentExtras(p, store, knobs, worktree, req.RoundID)
	if err != nil {
		return err
	}
	view := newViewer(format == jsonFormat)
	term, err := loop.Run(ctx, p, store, set, req, knobs, view.event, extra...)
	if err != nil {
		return err
	}
	return view.finish(term)
}

// optInDeath arms the parent-death signal when --die-with-caller is set
// and leaves the survive-by-default posture alone otherwise. Death is
// kernel-armed, before any setup: the parent's death must kill this
// process, not merely the pipe to it.
func optInDeath(die bool) error {
	if !die {
		return nil
	}
	return setParentDeathSignal()
}

// wireRound builds the provider and session store every CLI round runs
// through: the provider is built from the config the caller hands over —
// apply the CLI overrides first — and the store opens at the fixed
// session path.
func wireRound(cfg config.Config) (provider.Provider, *session.Store, error) {
	p, err := provider.New(cfg.Provider, nil)
	if err != nil {
		return nil, nil, err
	}
	path, err := session.DefaultPath()
	if err != nil {
		return nil, nil, err
	}
	store, err := session.Open(path)
	if err != nil {
		return nil, nil, err
	}
	return p, store, nil
}

// resolveResume resolves the session token uuid-first at the entry
// point; on resume, -a names the existing session instead. An empty
// token is a fresh round and passes through untouched.
func resolveResume(store *session.Store, resume, alias string) (string, error) {
	if resume == "" {
		return "", nil
	}
	uuid, _, err := store.Resolve(context.Background(), resume)
	if err != nil {
		return "", err
	}
	if alias != "" {
		if err := store.SetAlias(context.Background(), uuid, alias); err != nil {
			return "", err
		}
	}
	return uuid, nil
}

// parseRound parses round's flags and resolves the prompt: the remaining
// words, the -f file, or piped stdin, a validated --format, the session
// alias, the compaction override, and the thinking-knob and sampler
// overrides (§4).
func parseRound(args []string) (prompt, format string, ov roundOverrides, err error) {
	fs := flag.NewFlagSet("round", flag.ContinueOnError)
	promptFile := fs.String("f", "", "read the task prompt from this file")
	formatPtr := fs.String("format", "text", "output format: text or json")
	fs.StringVar(&ov.alias, "a", "", "name the session: fresh on round, the existing one on resume")
	fs.StringVar(&ov.alias, "alias", "", "same as -a")
	fs.Float64Var(&ov.compactFrac, "compact-frac", 0, "context fraction that compacts before a request, within (0, 1]; 1.0 = off (overrides the config file)")
	fs.StringVar(&ov.reasoningEffort, "reasoning-effort", "", "openai-face effort dial: low|medium|high (overrides the config file)")
	fs.StringVar(&ov.enableThinking, "enable-thinking", "", "openai-face qwen thinking toggle: true|false (overrides the config file)")
	fs.Var(&ov.templateKwargs, "chat-template-kwarg", "vLLM chat_template_kwargs entry k=v; repeatable")
	fs.Var(&ov.sampler, "sampler", "openai-face sampler knob k=v; repeatable")
	fs.BoolVar(&ov.skipToolCheck, "skip-tool-check", false, "end the round on the first turn without a tool call (prose-terminal, class no-delivery) instead of applying the no-tool-call tolerance")
	fs.BoolVar(&ov.dieWithCaller, "die-with-caller", false, "Linux: end the round when the direct parent process dies (kernel PR_SET_PDEATHSIG)")
	if err := fs.Parse(args); err != nil {
		return "", "", ov, err
	}
	// 0 is the unset sentinel, so only flag.Visit can tell an explicit
	// --compact-frac 0 from a flag the command line never named — and the
	// explicit 0 is refused: the help promises (0, 1], and letting it
	// through would silently run the config value instead.
	compactSet := false
	fs.Visit(func(f *flag.Flag) { compactSet = compactSet || f.Name == "compact-frac" })
	if compactSet && (math.IsNaN(ov.compactFrac) || ov.compactFrac <= 0 || ov.compactFrac > 1) {
		return "", "", ov, fmt.Errorf("--compact-frac must be within (0, 1] (1.0 = off), got %v", ov.compactFrac)
	}
	if prompt, err = readPrompt(*promptFile, fs.Args()); err != nil {
		return "", "", ov, err
	}
	switch *formatPtr {
	case "text", jsonFormat:
	default:
		return "", "", ov, fmt.Errorf("--format must be text or json, got %q", *formatPtr)
	}
	return prompt, *formatPtr, ov, nil
}

// roundOverrides carries the CLI's per-call overrides: the session alias,
// the compaction fraction, and the thinking-knob and sampler flags — set
// ones override the config file's values.
type roundOverrides struct {
	alias           string
	compactFrac     float64
	reasoningEffort string
	enableThinking  string // "true" | "false" | "" = leave the config value
	templateKwargs  kwargArgs
	sampler         kwargArgs
	// skipToolCheck ends the round on the first turn without a tool
	// call (prose-terminal) instead of applying the no-tool-call
	// tolerance.
	skipToolCheck bool
	// dieWithCaller opts out of the survive-by-default posture: the
	// kernel's parent-death signal ends the process when the direct
	// parent dies (Linux only).
	dieWithCaller bool
}

// kwargArgs accumulates repeated k=v flags (--chat-template-kwarg,
// --sampler).
type kwargArgs []string

func (k *kwargArgs) String() string { return strings.Join(*k, ", ") }

func (k *kwargArgs) Set(v string) error { *k = append(*k, v); return nil }

// applyOverrides folds the round flags over the loaded provider config.
// The kwarg value rides as JSON when it parses (false, 512, {...}) and as
// a string otherwise — templates compare booleans, so
// enable_thinking=false must not land as "false". Duplicate keys: last
// flag wins. The openai-face rule for a mismatched wire type is enforced
// where every path meets: provider.New.
func applyOverrides(p *config.Provider, ov roundOverrides) error {
	if ov.reasoningEffort != "" {
		p.ReasoningEffort = ov.reasoningEffort
	}
	switch ov.enableThinking {
	case "":
	case "true":
		t := true
		p.EnableThinking = &t
	case "false":
		f := false
		p.EnableThinking = &f
	default:
		return fmt.Errorf("--enable-thinking must be true or false, got %q", ov.enableThinking)
	}
	if len(ov.templateKwargs) > 0 {
		if p.ChatTemplateKwargs == nil {
			p.ChatTemplateKwargs = map[string]any{}
		}
		for _, kv := range ov.templateKwargs {
			k, v, ok := strings.Cut(kv, "=")
			if !ok || k == "" {
				return fmt.Errorf("--chat-template-kwarg must be k=v, got %q", kv)
			}
			var decoded any
			if err := json.Unmarshal([]byte(v), &decoded); err != nil {
				decoded = v
			}
			p.ChatTemplateKwargs[k] = decoded
		}
	}
	for _, kv := range ov.sampler {
		if err := setSampler(&p.Sampler, kv); err != nil {
			return err
		}
	}
	return nil
}

// setSampler folds one --sampler k=v pair into the typed knobs. The key
// set is closed: an unknown knob is a launch error naming it (D2), never
// a silent drop, and the value must decode as the knob's own number type
// — a malformed value fails the launch naming flag and knob. Repeated
// keys: last flag wins, mirroring --chat-template-kwarg.
func setSampler(s *config.Sampler, kv string) error {
	k, v, ok := strings.Cut(kv, "=")
	if !ok || k == "" {
		return fmt.Errorf("--sampler must be k=v, got %q", kv)
	}
	switch k {
	case "temperature":
		return setSamplerFloat(&s.Temperature, k, v)
	case "top_p":
		return setSamplerFloat(&s.TopP, k, v)
	case "top_k":
		return setSamplerInt(&s.TopK, k, v)
	case "min_p":
		return setSamplerFloat(&s.MinP, k, v)
	case "seed":
		return setSamplerInt(&s.Seed, k, v)
	case "frequency_penalty":
		return setSamplerFloat(&s.FrequencyPenalty, k, v)
	case "presence_penalty":
		return setSamplerFloat(&s.PresencePenalty, k, v)
	case "repetition_penalty":
		return setSamplerFloat(&s.RepetitionPenalty, k, v)
	case "repetition_context_size":
		return setSamplerInt(&s.RepetitionContextSize, k, v)
	case "no_repeat_ngram_size":
		return setSamplerInt(&s.NoRepeatNgramSize, k, v)
	case "ngram_window":
		return setSamplerInt(&s.NgramWindow, k, v)
	case "xtc_probability":
		return setSamplerFloat(&s.XTCProbability, k, v)
	case "xtc_threshold":
		return setSamplerFloat(&s.XTCThreshold, k, v)
	default:
		return fmt.Errorf("--sampler: unknown knob %q", k)
	}
}

// setSamplerFloat decodes one float knob into its slot; NaN and Inf are
// rejected at launch rather than poisoning every request's JSON encode
// mid-round.
func setSamplerFloat(dst **float64, k, v string) error {
	n, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return fmt.Errorf("--sampler %s: %v", k, err)
	}
	if math.IsNaN(n) || math.IsInf(n, 0) {
		return fmt.Errorf("--sampler %s: must be a finite number, got %q", k, v)
	}
	*dst = &n
	return nil
}

// setSamplerInt decodes one int knob into its slot.
func setSamplerInt(dst **int, k, v string) error {
	n, err := strconv.Atoi(v)
	if err != nil {
		return fmt.Errorf("--sampler %s: %v", k, err)
	}
	*dst = &n
	return nil
}

// cliDelivery is the CLI face's delivery shape: a round must deliver
// something, and hands owns no verdicts — embedders bring their own spec
// (§2.6, R4).
func cliDelivery() protocol.DeliverySpec {
	return protocol.DeliverySpec{
		Name: "deliver",
		Schema: json.RawMessage(`{
  "type": "object",
  "required": ["summary"],
  "properties": {
    "summary": {"type": "string", "description": "What this round did and found, for the caller."},
    "files_changed": {"type": "array", "items": {"type": "string"}, "description": "Worktree-relative paths this round created or edited."},
    "content": {"type": "string", "description": "The full deliverable this round produced, verbatim — the plan, the parsed output, the artifact text. Omit only when the round produced no deliverable beyond its work."}
  }
}`),
	}
}

// readPrompt resolves the prompt from its three channels (§5): the
// positional words, the -f file, or piped stdin — in that order; words and
// -f together are a usage error, and stdin counts only when piped, never
// a TTY.
func readPrompt(file string, words []string) (string, error) {
	prompt := strings.TrimSpace(strings.Join(words, " "))
	switch {
	case prompt != "" && file != "":
		return "", fmt.Errorf("the prompt comes from one channel: the words after the flags or -f, not both")
	case prompt != "":
		return prompt, nil
	case file != "":
		raw, err := os.ReadFile(file)
		if err != nil {
			return "", err
		}
		return string(raw), nil
	}
	if stat, err := os.Stdin.Stat(); err == nil && stat.Mode()&os.ModeCharDevice == 0 {
		raw, err := io.ReadAll(os.Stdin)
		if err != nil {
			return "", err
		}
		if p := strings.TrimSpace(string(raw)); p != "" {
			return p, nil
		}
	}
	return "", fmt.Errorf("a prompt is required: the words after the flags, -f prompt.md, or a piped stdin")
}

// loadConfig reads the fixed config path with a pointer at config init.
func loadConfig() (config.Config, error) {
	path, err := config.DefaultPath()
	if err != nil {
		return config.Config{}, err
	}
	cfg, err := config.Load(path)
	if err != nil {
		return config.Config{}, fmt.Errorf("%w (run `hands config init`, then fill in the provider)", err)
	}
	return cfg, nil
}

// subagentExtras is the CLI's composition-root wiring (spec 002, §6 step
// 6): the roster is the compiled-in scout plus the user-level markdown
// roster, so the task tool always rides the extras with at least the
// built-in present.
func subagentExtras(p provider.Provider, store *session.Store, knobs loop.Knobs, worktree, roundID string) ([]tools.Tool, error) {
	loaded, err := loadAgents()
	if err != nil {
		return nil, err
	}
	reg, err := subagents.NewRegistry(append(builtInAgents(), loaded...)...)
	if err != nil {
		return nil, err
	}
	runner := &subagents.Runner{
		Reg:       reg,
		Provider:  p,
		Store:     store,
		Knobs:     knobs,
		Worktree:  worktree,
		Delivery:  cliDelivery(),
		ReadRoots: hctx.SkillsDirs(worktree),
	}
	return []tools.Tool{tools.NewTask(runner.TaskFunc(roundID), reg.Roster())}, nil
}
