# hands — usage

hands is consumed by linking the Go module and calling `Run` in-process from the top-level `hands` package — the embedder's public face, forwarding to the internal loop (typed request and events from the `protocol` package, the stability contract) — or by driving the standalone `hands` CLI. Both faces run the same conversation loop; the CLI is the product face and the probe.

## Module face

```go
term, err := hands.Run(ctx, provider, store, toolSet, protocol.Request{...}, hands.Knobs{...}, func(ev protocol.Event) { ... })
```

- The `hands` package is the only surface an external module can link: Go's `internal` rule bars everything beneath `internal/`, so the façade aliases every type an embedder names (`hands.Provider`, `hands.SessionStore`, `hands.Tools`, `hands.Knobs`, `hands.Store`, `hands.Server`) and forwards the constructors — `hands.NewProvider(cfg, prices)`, `hands.OpenStore(path)`, `hands.DefaultStorePath()`, `hands.NewTools(worktree, delivery, skillsDirs...)`, `hands.NewServer(ctx, p, store, knobs)`, `hands.Listen()`, `hands.SocketPath()`.

- `protocol.Request` carries the round: caller-minted `RoundID`, `Session` (empty = fresh conversation, otherwise the UUID from a previous round's `started` event), `Worktree` (the jail root, resolved by you), `Prompt`, `System` additions, the `Delivery` spec (tool name + JSON schema), and `Budget.MaxTokens` — the one cap, opt-in; unset means unlimited.
- `hands.Knobs` carries the configured defaults: `WarnFrac` (budget warning threshold, default 0.70) and `Imports` (the `context.import` list for system assembly).
- `hands.Run` returns the round's one terminal event — `delivered` or `partial` with a nil error, `failed` with a classified error (`errors.Is` against the `protocol.Err*` sentinels). Every fact of the round arrives through the emit callback: `started` (session UUID first, so you can record it before completion), `tool_call`, `tool_result` (truncated), `text` (a settled assistant turn's reply, verbatim and uncapped — the round's model output as the model wrote it; a detected repetition tail is the one automatic cut, below), `usage`, `note`, `warning`, and exactly one terminal event last. The round's caller-visible output is the deliver payload plus these per-turn `text` events; the deliver `summary` alone is not the round's output.
- Sessions persist in `~/.config/hands/hands.db` (SQLite, WAL): every completed message INSERTs on arrival, a resume replays the rows, and failed rounds land there too. Passing the same `Session` UUID after a crash or a restart rebuilds the conversation — recovery is replay, never forensics (§5.3).
- The tool set comes from `tools.New(worktree, delivery, skillsDirs...)`: `list`, `read`, `grep`, `glob`, `note`, `edit`, `write`, `mv`, `rm`, `webfetch`, and the delivery tool, all jailed to the worktree (§2.3). The optional extra roots open the skills directories to the `read` path only.
- Budget: the token cap is the only brake, and only when you set it — at 70% of the cap a warning rides the next tool result and the event stream; the exceeded cap flips the round into a closing phase — delivery tool only, forced call, non-cancellable context, the 60s delivery window armed at the closing turn's first content-bearing stream event — and the round ends `partial` with the brake named, or `failed` if nothing delivers. With no cap set the round is unbounded: bounding a round in time or money is your policy, not hands's.
- Loop deaths are declared: `killed` (your context cancelled), `livelock` (the same successful call three times in a row), `stalled` (ten tool calls in a row all failed without a success), `no-delivery` (two consecutive turns without a tool call), `stuck` (stream silent for 20 minutes), `delivery-invalid` (the delivery tool refused its arguments twice), `context-window` (the preflight refused an oversized prompt), plus the provider taxonomy (`terminal`, `retriable`, `api-exhausted`). A schema-violating delivery never fails the round: it warns once and closes `partial` with the payload salvaged.
- Repetition tails are cropped automatically — no knob: when a settled assistant turn degenerates into repeating itself (any 8-word span occurring 5+ times, or spans occurring at least twice that together cover more than 30% of the reply's words), the reply is cut at the loop's first occurrence and the tail replaced with `[...repeated N×, truncated]`, N being the span's recurrence count. The trimmed form is what the `text` event carries, what the store keeps, and what every later request sees — the degenerate tail lands nowhere. The thresholds are constants pending real-world evidence; no configuration surface exists until a false positive demands one.
- Prose-terminal rounds, opt-in per round: set `Request.SkipToolCheck` (`hands round --skip-tool-check`, honored by `resume` too). The no-tool-call tolerance is skipped outright — the first turn that makes no tool call ends the round `failed` with class `no-delivery` ("prose-terminal: …"), no reminder and no strikes, and a completely empty turn ends it the same way. For prose-first rounds whose deliverable is the reply itself: the reply already crossed as a `text` event and sits in the store before the terminal, so nothing strands. Rounds without the flag keep the two-strike tolerance unchanged.

## CLI

```text
hands round [-f prompt.md] [--format text|json] [--die-with-caller] [prompt words...]
hands resume <uuid> [-f prompt.md] [--format text|json] [--die-with-caller] [prompt words...]
hands export <uuid>
hands sessions
hands serve [--die-with-caller]
hands cancel <round-id>
hands config init
```

- `hands round` runs one round with the process's working directory as the worktree — called from a folder, hands reads that folder (§2.3). The prompt comes from the remaining words, `-f`, or piped stdin (read only when piped, never a TTY); the words and `-f` together are a usage error. Exit code 0 on `delivered`/`partial`, 1 on `failed`.
- `hands resume <uuid>` continues a stored session in a new process; the prompt rides the same three channels as `round`, and the model sees the full replayed history.
- Survive by default: a round or server outlives its caller. The Go runtime would otherwise kill the process on SIGPIPE to stdout/stderr the moment the caller's pipe closed — losing the work since the last persisted message — so `round`, `resume`, and `serve` ignore SIGPIPE and run to their own terminal, landing in the store for later collection (`hands export`, `hands resume`, or a serve reattach). `export`, `replay`, and `sessions` keep the default death so the Unix `| head` contract holds. Death is opt-in: `--die-with-caller` arms the kernel's parent-death signal (`prctl(PR_SET_PDEATHSIG, SIGTERM)`), ending the process the instant its direct parent dies, through the same graceful terminal a Ctrl-C takes. Linux only — the flag refuses elsewhere — and a caller that dies mid-startup is an error, never a parentless round.
- A surviving round finishes blind into the store. A caller that resumes over the same session instead of reattaching or collecting creates two drivers on one conversation: collect, reattach, or pass `--die-with-caller`.
- `hands cancel <round-id>` kills one serve-hosted round through the serve socket — the CLI face of the websocket `cancel` op. It dials `~/.config/hands/hands.sock`, rides the round, and exits 0 printing the round's terminal event (kind, class, reason); a round already finished exits 0 with `round already finished: <kind>`; an unknown round, an evicted buffer, or any other reject exits nonzero with the reject's reason; a missing round-id exits nonzero with the usage line.
- Text mode (default) prints readable progress to stderr — session token, tool calls and results, usage, warnings — and the delivery payload as indented JSON on stdout. `--format json` writes the exact `protocol.Event` stream to stdout, one JSON object per line, and nothing else on stdout (D9).
- `hands export <uuid>` prints the session's store rows as JSONL — the grep/probe lens over the durable truth (§2.2).
- `hands sessions` lists stored sessions, newest first, with message counts.
- `hands config init` writes the default `~/.config/hands/config.yaml`; it refuses to overwrite an existing file.

## Agents (subagents)

Every `hands round` and `hands resume` offers the model a `task` tool. The roster behind it is the built-in **scout** plus the operator's markdown roster; with no files at all, `task` still offers scout. Scout is read-only recon — it sees only `list`, `read`, `grep`, and `glob` — and runs on the parent round's model.

The markdown roster lives at `~/.config/hands/agents/*.md`, user-level only: hands reads no project-local agent directory. One file is one agent — YAML frontmatter, then the agent's system prompt as the body:

```markdown
---
name: reviewer
description: Reads a diff or a file set and reports risks, bugs, and style breaks, ordered by severity.
tools: list, read, grep, glob
---
You are a code reviewer. Work only from what you can read in the worktree.
Report concrete findings with file:line references, most severe first.
Say plainly when you find nothing.
```

The frontmatter field set is closed: `name` and `description` are required (the description is the line the parent model sees when choosing an agent), `tools` is an optional comma-separated allowlist (absent = the full standard tool set; the delivery tool always survives scoping so the child can close), and `model` optionally overrides the provider model for this agent (absent = the parent's model). Loading is strict like the config file: an unknown frontmatter key, a missing `name` or `description`, an empty body, two files claiming one name, or a file defining `scout` is a startup error naming the offending file(s).

A child runs as an ordinary round in its own fresh session: it sees nothing of the parent's conversation, so the prompt must carry the whole task, and it never gets the `task` tool itself — a subagent cannot spawn further subagents. The tool result carries each child's final delivery plus a one-line usage summary, capped at 50 KB per child; the child's full text stays in its own session, reachable through `hands export` and `hands resume`.

One call delegates one task — `{"name", "prompt"}` — or up to 8 in parallel — `{"tasks": [{"name", "prompt"}, ...]}`, 4 running at once. Parallel results come back as one section per task in request order, each with its usage line; a failed child renders as its own error section (with whatever usage it spent) while its siblings' results survive, so the parent can retry just the failed one. Child sessions link to the spawning round, so a child's session UUID gives the full forensic record.

The markdown roster is the CLI's surface; in Go a consumer registers subagents programmatically at the composition root — the core ships no file discovery.

## Serve (WebSocket transport)

`hands serve` hosts the same loop behind a WebSocket transport for process-separated consumers (§5.1, R9/R10). It listens on the hardcoded unix socket `~/.config/hands/hands.sock`, created with mode 0600 — the socket's filesystem permissions are the auth: no token, no TCP. A second serve on a socket a live process still answers refuses to start; a stale socket from a dead process is replaced. One connection carries both directions as JSON envelope frames; the event inside is the exact `protocol.Event` the CLI's `--format json` face speaks (D9), with `round_id` and `seq` riding in the event itself.

Caller → hands frames (the envelope is versioned: `v` names the caller's version and may be omitted, meaning the pre-versioning shape; a frame naming a version newer than the server speaks is refused with a connection-local `failed` event):

```json
{"op":"start","request":{...protocol.Request...}}
{"op":"cancel","round_id":"r1"}
{"op":"attach","round_id":"r1","after_seq":4}
{"op":"status"}
```

- `start` runs one round on the connection that sent it and streams its events from the first. `round_id` is caller-minted and cannot be reused within the serve process's lifetime — a round's buffer is the attach key (§5.3).
- `cancel` cooperatively kills a live round; the round's own `failed` terminal is the answer (the vocabulary has no ack frames), and its reason names the trigger: `canceled by a cancel request`. Outcomes are typed, never silent: canceling a finished round answers a `failed` event saying so (`already finished`), a cancel naming an evicted round's id answers `already finished, buffer evicted` (the newest 64 evicted ids are remembered, like attach), and an unknown round answers `no such round` — each a connection-local `failed` event with `seq` `-1`.
- `attach` re-rides a round from a cursor: it replays every buffered event with `seq > after_seq` (omitted or `-1` = from the first), then rides live. The newest 64 finished rounds keep their in-memory buffers, terminal included, so a late attach gets the whole round; older buffers are evicted to keep a live daemon's memory bounded, and attaching to an evicted round answers "buffer no longer kept" — itself remembered only for the newest 64 evicted rounds, so an id evicted from even that answers "no such round" — re-drive through the session UUID (`session` on a new `start`) instead, the same path a serve restart sends you down (§5.3).
- `status` answers a `round_status` event carrying the registry snapshot: every registered round's `id`, whether it is still `live` (false = its terminal is buffered), and its `events` count. Evicted rounds are not listed; rounds list ids in sorted order. Like a control-plane reject it is connection-local (`seq` `-1`, never buffered into any round's history) and carries no terminal kind, so a connection riding only for a terminal keeps waiting past it — answer it on its own, or drain-and-ignore while riding.

Hands → caller frames: `{"op":"event","event":{...protocol.Event...}}` — exactly one terminal event last, as everywhere.

- Backpressure never blocks a round: each connection has its own bounded outbound queue, and a consumer that falls too far behind is disconnected — it reattaches with its cursor to receive the gap.
- Control-plane mistakes — unknown round, cursor past the round's end, reused or missing `round_id`, unknown op, an unparseable frame — arrive as connection-local `failed` events with `seq` `-1`; they are never buffered into a round's history.
- Liveness is two layers: WebSocket ping/pong per connection (a missed pong drops the connection), stream-silence per round unchanged (§2.8).
- A round's lifetime is its own, not its audience's: a driver that dies or times out mid-round leaves the round running to its terminal with zero riders — the detach-default that lets a later connection attach and adopt it — and reaping an unwanted round is the driver's job via `cancel`; `status` is the zero-side-effect probe for the "is anything still live" question.
- Shutdown on SIGINT/SIGTERM cancels live rounds through their terminal events — each reason reading `server shutting down` — and waits for them — a braked round runs out its own closing window — then flushes every connected rider's queue (bounded: a rider that cannot read within the grace loses its tail and reattaches for the gap) before dropping the connections and removing the socket; sessions persist in `hands.db`, so callers resume by UUID (§5.3).

## Configuration

`~/.config/hands/config.yaml` — provider-only (§4): `provider.type` (`anthropic` | `openai`, required), `url` (the endpoint base; on the openai face it must carry the version root — `…/v1`, `…/v4`, or equivalent, e.g. `https://api.openai.com/v1` — and hands appends `/chat/completions`; this follows the OpenAI SDK convention and is a breaking change: bare-origin bases like `https://api.openai.com` must be re-spelled with the version root — while a value already naming the full path, e.g. an OpenAI-compatible `…/v4/chat/completions`, is still used verbatim; the anthropic face keeps its bare-origin convention, defaulting to `https://api.anthropic.com` with `/v1/messages` appended), `key`, `model`, `timeout_ms` (the per-read idle on a silent response body; unset = unlimited — a slow prefill may run as long as the engine needs, and event liveness is the round's stream-silence watchdog), `header_timeout_ms` (the header-phase clock — dial, request write, and the wait for response headers; unset = 300s, a positive value rides verbatim, explicit `0` = unlimited — a self-host whose cold load or prefill pushes headers past the default), `context_tokens` (the window-preflight sizing knob, default 200000), `max_output_tokens`, `thinking`, plus the openai-face thinking knobs `reasoning_effort` (`low|medium|high|""`), `enable_thinking` (`true|false`, unset omits the field), and `chat_template_kwargs` (a map merged verbatim into the request body — the vLLM spelling, e.g. `enable_thinking: false`; refused when `type` is `anthropic`). `hands round` overrides them per call: `--reasoning-effort`, `--enable-thinking`, `--chat-template-kwarg k=v` (repeatable). Plus `context.import` (CLI names whose global context embeds read-only — one surveyed harness today; the accepted names are listed by the load error when you pass an unknown one) and `run` (`warn_frac`). Unknown fields anywhere are load errors. Credentials can also ride per-request for module consumers (D2); the CLI takes them from this file.

The openai-face sampler knobs ride only `hands round`'s `--sampler k=v` flag — repeatable, and a key repeated across flags is last-wins like `--chat-template-kwarg` — never the config file, which rejects sampler keys as unknown fields. The key set is closed: an unknown key, or a value that does not decode as the key's number type, is a launch error naming the key. A sampler flag set while `provider.type` is `anthropic` refuses to start. Unset knobs send nothing, and the serving provider applies its own baked defaults; a knob set to an explicit zero is still sent (`--sampler temperature=0`). Keys are the serving stack's own field names, verbatim:

| key | type |
| --- | --- |
| `temperature` | float |
| `top_p` | float |
| `top_k` | int |
| `min_p` | float |
| `seed` | int |
| `frequency_penalty` | float |
| `presence_penalty` | float |
| `repetition_penalty` | float |
| `repetition_context_size` | int |
| `no_repeat_ngram_size` | int |
| `ngram_window` | int |
| `xtc_probability` | float |
| `xtc_threshold` | float |

The §3.4 price table (`cost_source: price_table`) is an embedder capability — `hands.NewProvider`'s second argument; the CLI passes nil and runs `tokens_only` or `reported`. Set `HANDS_LOG=debug` for an operational stderr log at the seams the event stream cannot see (wire retries, the serve lifecycle); unset, hands logs nothing.

## Context and skills

- `~/.config/hands/context/*.md` — operator-authored global context, embedded in every round.
- `<worktree>/.hands/HANDS.md` and `<worktree>/.hands/context/*.md` — project-authored local context.
- `~/.config/hands/skills/` and `<worktree>/.hands/skills/` — skills: named markdown files whose first heading is the description. The system prompt carries only the index; the model fetches a body with `read` (skill files may use their absolute path — the only absolute paths the read path accepts).
- Assembly order is fixed and cache-stable (§2.9): harness rules → environment → global context → local context → imported CLI context → caller system additions → skills index → repo map. The system prompt assembles once per `hands.Run` and stays byte-identical for the round.
- Unattended by design: hands never asks for permission mid-round. The path jail confines what tools may touch; it does not sandbox — wrap hands in your own isolation layer (§2.3).
