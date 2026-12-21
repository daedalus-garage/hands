package loop

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/daedalus-garage/hands/internal/provider"
	"github.com/daedalus-garage/hands/protocol"
)

// The turn-end native salvage pass (internal/loop/native.go) is pinned
// twice: the pure scanner table over the whole format catalog, and the
// turn() wiring against a scripted provider — the recovered call runs for
// real, the markup stays out of recorded history, and every guard holds.

// offeredTools builds the offered-name guard the way turn() does: nameIn
// over the wire tool defs.
func offeredTools(names ...string) func(string) bool {
	defs := make([]provider.Tool, len(names))
	for i, n := range names {
		defs[i] = provider.Tool{Name: n}
	}
	return nameIn(defs)
}

type nativeWant struct {
	name string
	args string
}

type nativeSample struct {
	name     string
	text     string
	offered  []string
	want     []nativeWant // expected calls, document order; IDs asserted as native_<n>
	residual string       // the text after salvage
	keepText bool         // residual must be the input byte-for-byte (no salvage)
}

var nativeSamples = []nativeSample{
	// Family A1 — MiMo/Nemotron: the observed killer shape, wrapper
	// optional, stray trailing </tool_call> tolerated.
	{
		name:     "A1 bare function tag",
		text:     `<function=read>{"path":"notes.txt"}</function>`,
		offered:  []string{"read", "grep", "deliver"},
		want:     []nativeWant{{"read", `{"path":"notes.txt"}`}},
		residual: "",
	},
	{
		name:     "A1 wrapped with stray close, whole span stripped",
		text:     "<tool_call>\n<function=read>{\"path\":\"notes.txt\"}</function>\n</tool_call>",
		offered:  []string{"read", "grep", "deliver"},
		want:     []nativeWant{{"read", `{"path":"notes.txt"}`}},
		residual: "",
	},
	{
		name:     "A1 prose kept around the stripped block",
		text:     "Sure.\n<function=grep>{\"pattern\":\"alpha\"}</function>\nOn it.",
		offered:  []string{"read", "grep", "deliver"},
		want:     []nativeWant{{"grep", `{"pattern":"alpha"}`}},
		residual: "Sure.\n\nOn it.",
	},
	// Family A2 — antml/Claude-traced invokes: args are the parameter map.
	{
		name:     "A2 antml invoke",
		text:     "<function_calls>\n<invoke name=\"read\">\n<parameter key=\"path\">notes.txt</parameter>\n</invoke>\n</function_calls>",
		offered:  []string{"read", "grep", "deliver"},
		want:     []nativeWant{{"read", `{"path":"notes.txt"}`}},
		residual: "",
	},
	{
		name:     "A2 two invokes in one block, order kept",
		text:     "<function_calls><invoke name=\"read\"><parameter key=\"path\">a.txt</parameter></invoke><invoke name=\"grep\"><parameter key=\"pattern\">alpha</parameter></invoke></function_calls>",
		offered:  []string{"read", "grep", "deliver"},
		want:     []nativeWant{{"read", `{"path":"a.txt"}`}, {"grep", `{"pattern":"alpha"}`}},
		residual: "",
	},
	// Family B — JSON wrappers.
	{
		name:     "B1 Hermes wrapper, object arguments",
		text:     "<tool_call>{\"name\": \"read\", \"arguments\": {\"path\": \"notes.txt\"}}</tool_call>",
		offered:  []string{"read", "grep", "deliver"},
		want:     []nativeWant{{"read", `{"path": "notes.txt"}`}},
		residual: "",
	},
	{
		name:     "B1 Hermes wrapper, JSON-string arguments",
		text:     "<tool_call>{\"name\":\"read\",\"arguments\":\"{\\\"path\\\": \\\"notes.txt\\\"}\"}</tool_call>",
		offered:  []string{"read", "grep", "deliver"},
		want:     []nativeWant{{"read", `{"path": "notes.txt"}`}},
		residual: "",
	},
	{
		name:     "B2 Mistral array, calls in document order",
		text:     "[TOOL_CALLS][{\"name\":\"read\",\"arguments\":{\"path\":\"a.txt\"}},{\"name\":\"grep\",\"arguments\":{\"pattern\":\"alpha\"}}]",
		offered:  []string{"read", "grep", "deliver"},
		want:     []nativeWant{{"read", `{"path":"a.txt"}`}, {"grep", `{"pattern":"alpha"}`}},
		residual: "",
	},
	{
		name:     "B3 Llama python_tag with parameters",
		text:     "<|python_tag|>{\"name\": \"read\", \"parameters\": {\"path\": \"notes.txt\"}}",
		offered:  []string{"read", "grep", "deliver"},
		want:     []nativeWant{{"read", `{"path": "notes.txt"}`}},
		residual: "",
	},
	{
		name:     "B4 GLM-4 name line with fenced args",
		text:     "<tool_call>read\n```json\n{\"path\": \"notes.txt\"}\n```</tool_call>",
		offered:  []string{"read", "grep", "deliver"},
		want:     []nativeWant{{"read", `{"path": "notes.txt"}`}},
		residual: "",
	},
	{
		name:     "B5 Phi-4 functools bracket",
		text:     "functools[{\"name\": \"read\", \"arguments\": {\"path\": \"notes.txt\"}}]",
		offered:  []string{"read", "grep", "deliver"},
		want:     []nativeWant{{"read", `{"path": "notes.txt"}`}},
		residual: "",
	},
	// Family C — special-token blocks.
	{
		name:     "C1 DeepSeek special tokens, fenced args",
		text:     "<｜tool▁calls▁begin｜><｜tool▁call▁begin｜>function<｜tool▁sep｜>read\n```json\n{\"path\": \"notes.txt\"}\n```<｜tool▁call▁end｜><｜tool▁calls▁end｜>",
		offered:  []string{"read", "grep", "deliver"},
		want:     []nativeWant{{"read", `{"path": "notes.txt"}`}},
		residual: "",
	},
	{
		name:     "C2 Kimi special tokens",
		text:     "<|tool_calls_section_begin|><|tool_call_begin|>functions.read:1<|tool_call_argument_begin|>{\"path\": \"notes.txt\"}<|tool_call_end|><|tool_calls_section_end|>",
		offered:  []string{"read", "grep", "deliver"},
		want:     []nativeWant{{"read", `{"path": "notes.txt"}`}},
		residual: "",
	},
	// Ordering and strip semantics across blocks.
	{
		name:     "two blocks: order kept, prose between kept",
		text:     "<tool_call>{\"name\":\"read\",\"arguments\":{\"path\":\"a.txt\"}}</tool_call>\nthinking\n<tool_call>{\"name\":\"grep\",\"arguments\":{\"pattern\":\"alpha\"}}</tool_call>",
		offered:  []string{"read", "grep", "deliver"},
		want:     []nativeWant{{"read", `{"path":"a.txt"}`}, {"grep", `{"pattern":"alpha"}`}},
		residual: "\nthinking\n",
	},
	{
		name:     "offered block salvaged beside an unknown block kept verbatim",
		text:     "<function=ghost>{\"x\":1}</function>\n<function=read>{\"path\":\"a.txt\"}</function>",
		offered:  []string{"read", "grep", "deliver"},
		want:     []nativeWant{{"read", `{"path":"a.txt"}`}},
		residual: "<function=ghost>{\"x\":1}</function>\n",
	},
	// Negatives — every no-salvage case must leave the text byte-identical.
	{
		name:     "unknown name stays prose",
		text:     `<function=ghost>{"path":"notes.txt"}</function>`,
		offered:  []string{"read", "grep", "deliver"},
		keepText: true,
	},
	{
		name:     "invalid JSON inside a closed tag stays prose",
		text:     "<function=read>{\"path\": \"notes.txt\"}}</function>",
		offered:  []string{"read", "grep", "deliver"},
		keepText: true,
	},
	{
		name:     "non-object arguments rejected",
		text:     "<tool_call>{\"name\":\"read\",\"arguments\":42}</tool_call>",
		offered:  []string{"read", "grep", "deliver"},
		keepText: true,
	},
	{
		name:     "wrapper without a name and without a tag name stays prose",
		text:     "<tool_call>{\"arguments\":{\"path\":\"a.txt\"}}</tool_call>",
		offered:  []string{"read", "grep", "deliver"},
		keepText: true,
	},
	{
		name:     "truncated invoke inside a closed antml block keeps the block prose",
		text:     "<function_calls><invoke name=\"read\"><parameter key=\"path\">a.txt</parameter></invoke><invoke name=\"grep\"></function_calls>",
		offered:  []string{"read", "grep", "deliver"},
		keepText: true,
	},
	// Truncation negatives for every family whose scanner guards one: the
	// block never converts, the text stays byte-for-byte.
	{
		name:     "truncated string inside a closed tool_call keeps the text (B1)",
		text:     `<tool_call>{"name": "read", "arguments": {"path": "notes.txt</tool_call>`,
		offered:  []string{"read", "grep", "deliver"},
		keepText: true,
	},
	{
		name:     "truncated TOOL_CALLS array keeps the text (B2)",
		text:     `[TOOL_CALLS][{"name": "read", "arguments": {"path": "notes.txt"}}`,
		offered:  []string{"read", "grep", "deliver"},
		keepText: true,
	},
	{
		name:     "truncated functools array keeps the text (B5)",
		text:     `functools[{"name": "grep", "arguments": {"pattern": "alpha"}}`,
		offered:  []string{"read", "grep", "deliver"},
		keepText: true,
	},
	{
		name:     "truncated python_tag payload keeps the text (B3)",
		text:     `<|python_tag|>{"name": "read", "parameters": {"path": "notes.txt"}`,
		offered:  []string{"read", "grep", "deliver"},
		keepText: true,
	},
	{
		name:     "dangling call begin inside a closed C1 section keeps the text",
		text:     "<｜tool▁calls▁begin｜><｜tool▁call▁begin｜>function<｜tool▁sep｜>read\n```json\n{\"path\": \"notes.txt\"}\n```<｜tool▁calls▁end｜>",
		offered:  []string{"read", "grep", "deliver"},
		keepText: true,
	},
	{
		name:     "truncated C2 args keep the section prose",
		text:     "<|tool_calls_section_begin|><|tool_call_begin|>functions.read:1<|tool_call_argument_begin|>{\"path\": \"notes.txt\"<|tool_call_end|><|tool_calls_section_end|>",
		offered:  []string{"read", "grep", "deliver"},
		keepText: true,
	},
	{
		name:     "prose with a bare < is byte-identical",
		text:     "compare a < b in the diff",
		offered:  []string{"read", "grep", "deliver"},
		keepText: true,
	},
	{
		name:     "TOOL_CALLS prefix without an array is byte-identical",
		text:     "I said [TOOL_CALLS] out loud",
		offered:  []string{"read", "grep", "deliver"},
		keepText: true,
	},
	{
		name:     "empty offered set salvages nothing",
		text:     `<function=read>{"path":"notes.txt"}</function>`,
		keepText: true,
	},
}

// sameJSON compares two args payloads structurally: raw bytes differ by
// the family's own spacing, the arguments are what matters.
func sameJSON(a, b json.RawMessage) bool {
	var av, bv any
	if json.Unmarshal(a, &av) != nil {
		return false
	}
	if json.Unmarshal(b, &bv) != nil {
		return false
	}
	return reflect.DeepEqual(av, bv)
}

// The catalog table: every family sample recovers the expected calls in
// document order with synthesized native_<n> ids, the residual text is
// exactly the strip semantics, and every negative — unknown names,
// invalid JSON, and a truncated block per guarded family — leaves the
// input byte-for-byte.
func TestNativeSalvageFamilyCatalog(t *testing.T) {
	for _, tt := range nativeSamples {
		t.Run(tt.name, func(t *testing.T) {
			calls, residual := salvageNativeCalls(tt.text, offeredTools(tt.offered...))
			if len(calls) != len(tt.want) {
				t.Fatalf("salvaged %d calls (%+v), want %d", len(calls), calls, len(tt.want))
			}
			for i, got := range calls {
				if want := fmt.Sprintf("native_%d", i+1); got.ID != want {
					t.Errorf("call %d id %q, want %q", i, got.ID, want)
				}
				if got.Name != tt.want[i].name {
					t.Errorf("call %d name %q, want %q", i, got.Name, tt.want[i].name)
				}
				if !sameJSON(got.Args, json.RawMessage(tt.want[i].args)) {
					t.Errorf("call %d args %s, want %s", i, got.Args, tt.want[i].args)
				}
			}
			wantText := tt.residual
			if tt.keepText {
				wantText = tt.text
			}
			if residual != wantText {
				t.Errorf("residual %q, want %q", residual, wantText)
			}
		})
	}
}

// A text-only turn carrying a native call for an offered tool runs the
// call: the residual reply crosses as the text event, the recovered call
// executes on the real tool set, and the recorded history holds the
// markup-free assistant turn — the imitation spiral is what the salvage
// exists to break.
func TestNativeSalvageTurnRunsRecoveredCall(t *testing.T) {
	h := newHarness(t)
	p := newFakeProvider(0, 0,
		fakeTurn{Text: "Let me check.\n<function=read>{\"path\":\"notes.txt\"}</function>"},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c2", `{"summary": "delivered after salvage"}`)}},
	)
	req := testRequest(h.worktree, "work")
	res := runRound(h, nil, p, req, Knobs{})

	session := assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventDelivered {
		t.Fatalf("terminal %s (err %v), want delivered after the salvaged call ran", term.Kind, res.err)
	}
	wantKinds(t, res, "started", "text", "tool_call", "tool_result", "tool_call", "tool_result", "delivered")

	var texts []string
	var salvaged protocol.ToolCall
	for _, ev := range res.events {
		switch payload := ev.Payload.(type) {
		case protocol.TextPayload:
			texts = append(texts, payload.Text)
		case protocol.ToolCallPayload:
			if salvaged.ID == "" {
				salvaged = payload.Call
			}
		}
	}
	if len(texts) != 1 || texts[0] != "Let me check.\n" {
		t.Errorf("text events carried %q, want only the residual reply with the markup stripped", texts)
	}
	if salvaged.ID != "native_1" || salvaged.Name != "read" {
		t.Errorf("first call %q/%q, want the salvaged native_1/read", salvaged.ID, salvaged.Name)
	}

	replay, err := h.store.Replay(context.Background(), session)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	wantRows := []protocol.MessageKind{
		protocol.MessageSystem, protocol.MessageUser,
		protocol.MessageToolCall, protocol.MessageToolResult,
		protocol.MessageToolCall, protocol.MessageToolResult,
	}
	if len(replay) != len(wantRows) {
		t.Fatalf("replay holds %d rows, want %d", len(replay), len(wantRows))
	}
	for i := range wantRows {
		if replay[i].Kind != wantRows[i] {
			t.Errorf("replay row %d is %s, want %s", i, replay[i].Kind, wantRows[i])
		}
	}
	assistant := replay[2]
	if assistant.Text != "Let me check.\n" {
		t.Errorf("recorded assistant text %q, want the residual with the native block stripped", assistant.Text)
	}
	if len(assistant.Calls) != 1 || assistant.Calls[0].ID != "native_1" || assistant.Calls[0].Name != "read" {
		t.Errorf("recorded calls %+v, want the one salvaged native_1/read", assistant.Calls)
	}
	if !strings.Contains(replay[3].Text, "alpha line") {
		t.Errorf("stored tool result %q lost the read's content — the salvaged call did not run", replay[3].Text)
	}
}

// Two salvaged turns in one round: the second salvage must number past
// the first — the runner re-mints ids against the conversation, so a
// colliding second native_1 would break §5.3's answeredness keying on
// the recorded history — and its call must run for real.
func TestNativeSalvageNumbersAcrossTurns(t *testing.T) {
	h := newHarness(t)
	p := newFakeProvider(0, 0,
		fakeTurn{Text: `<function=read>{"path":"notes.txt"}</function>`},
		fakeTurn{Text: `<function=grep>{"pattern":"beta"}</function>`},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c3", `{"summary": "delivered after both salvages"}`)}},
	)
	req := testRequest(h.worktree, "work")
	res := runRound(h, nil, p, req, Knobs{})

	session := assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventDelivered {
		t.Fatalf("terminal %s (err %v), want delivered after both salvaged calls ran", term.Kind, res.err)
	}
	wantKinds(t, res, "started", "tool_call", "tool_result", "tool_call", "tool_result", "tool_call", "tool_result", "delivered")

	var ids []string
	var results []string
	for _, ev := range res.events {
		switch payload := ev.Payload.(type) {
		case protocol.ToolCallPayload:
			ids = append(ids, payload.Call.ID)
		case protocol.ToolResultPayload:
			results = append(results, payload.Text)
		}
	}
	if len(ids) != 3 || ids[0] != "native_1" || ids[1] != "native_2" || ids[2] != "c3" {
		t.Errorf("call ids %v, want native_1 then native_2 — not a colliding native_1 — then c3", ids)
	}
	if len(results) != 3 || !strings.Contains(results[0], "alpha line") || !strings.Contains(results[1], "beta line") {
		t.Errorf("tool results %q, want both salvaged calls to have run for real", results)
	}

	replay, err := h.store.Replay(context.Background(), session)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if len(replay) != 8 {
		t.Fatalf("replay holds %d rows, want 8", len(replay))
	}
	for i, id := range []string{"native_1", "native_2", "c3"} {
		if replay[2+2*i].Calls[0].ID != id || replay[3+2*i].CallID != id {
			t.Errorf("rows %d/%d do not pair call %s with its result", 2+2*i, 3+2*i, id)
		}
	}
}

// The §5.3 scenario the re-mint exists for: round one salvages native_1
// and answers it; round two resumes the session and salvages again — the
// replayed history holds native_1, so the new call must be minted past
// that floor as native_2, never a reused native_1.
func TestNativeSalvageAfterResumeNumbersPastTheReplayedFloor(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	p1 := newFakeProvider(0, 0,
		fakeTurn{Text: `<function=read>{"path":"notes.txt"}</function>`},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c2", `{"summary": "round one delivered"}`)}},
	)
	req := testRequest(h.worktree, "round one")
	res := runRound(h, ctx, p1, req, Knobs{})
	session := assertStream(t, res, req.RoundID)
	if term := terminalOf(t, res); term.Kind != protocol.EventDelivered {
		t.Fatalf("round one terminal %s (err %v), want delivered", term.Kind, res.err)
	}

	p2 := newFakeProvider(0, 0,
		fakeTurn{Text: `<function=grep>{"pattern":"beta"}</function>`},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c4", `{"summary": "round two delivered"}`)}},
	)
	req2 := testRequest(h.worktree, "round two")
	req2.RoundID = "round-2"
	req2.Session = session
	res2 := runRound(h, ctx, p2, req2, Knobs{})
	assertStream(t, res2, req2.RoundID)
	term := terminalOf(t, res2)
	if term.Kind != protocol.EventDelivered {
		t.Fatalf("round two terminal %s (err %v), want delivered", term.Kind, res2.err)
	}
	wantKinds(t, res2, "started", "tool_call", "tool_result", "tool_call", "tool_result", "delivered")

	var ids []string
	var results []string
	for _, ev := range res2.events {
		switch payload := ev.Payload.(type) {
		case protocol.ToolCallPayload:
			ids = append(ids, payload.Call.ID)
		case protocol.ToolResultPayload:
			results = append(results, payload.Text)
		}
	}
	if len(ids) != 2 || ids[0] != "native_2" || ids[1] != "c4" {
		t.Errorf("round two call ids %v, want the resumed salvage minted past the replayed floor as native_2, then c4", ids)
	}
	if len(results) != 2 || !strings.Contains(results[0], "beta line") {
		t.Errorf("round two tool results %q, want the resumed salvage to have run for real", results)
	}
}

// Native markup naming an unoffered tool stays prose: the text event
// carries it verbatim, the store records a plain assistant turn, and the
// round continues on the existing no-tool tolerance.
func TestNativeSalvageTurnKeepsUnknownNameAsProse(t *testing.T) {
	h := newHarness(t)
	markup := `<function=ghost>{"x":1}</function>`
	p := newFakeProvider(0, 0,
		fakeTurn{Text: markup},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c1", `{"summary": "delivered"}`)}},
	)
	req := testRequest(h.worktree, "work")
	res := runRound(h, nil, p, req, Knobs{})

	session := assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventDelivered {
		t.Fatalf("terminal %s (err %v), want delivered", term.Kind, res.err)
	}
	wantKinds(t, res, "started", "text", "tool_call", "tool_result", "delivered")
	for _, ev := range res.events {
		if p, ok := ev.Payload.(protocol.TextPayload); ok && p.Text != markup {
			t.Fatalf("text event %q, want the unknown-name markup verbatim", p.Text)
		}
	}
	replay, err := h.store.Replay(context.Background(), session)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if len(replay) != 6 {
		t.Fatalf("replay holds %d rows, want 6", len(replay))
	}
	assistant := replay[2]
	if assistant.Kind != protocol.MessageAssistant || assistant.Text != markup {
		t.Errorf("recorded assistant row %s/%q, want the markup kept verbatim as prose", assistant.Kind, assistant.Text)
	}
}

// A turn that already carried a structured call is never scanned: its text
// settles verbatim beside the call, native markup included.
func TestNativeSalvageSkippedWhenCallsCarried(t *testing.T) {
	h := newHarness(t)
	markup := `<function=ghost>{"x":1}</function>`
	p := newFakeProvider(0, 0,
		fakeTurn{Text: markup, Calls: []protocol.ToolCall{deliverCall("c1", `{"summary": "done"}`)}},
	)
	req := testRequest(h.worktree, "work")
	res := runRound(h, nil, p, req, Knobs{})

	session := assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventDelivered {
		t.Fatalf("terminal %s (err %v), want delivered", term.Kind, res.err)
	}
	wantKinds(t, res, "started", "text", "tool_call", "tool_result", "delivered")
	for _, ev := range res.events {
		if p, ok := ev.Payload.(protocol.TextPayload); ok && p.Text != markup {
			t.Fatalf("text event %q, want the markup verbatim — the salvage must not run on a turn that carried a structured call", p.Text)
		}
	}
	replay, err := h.store.Replay(context.Background(), session)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if len(replay) != 4 {
		t.Fatalf("replay holds %d rows, want 4", len(replay))
	}
	assistant := replay[2]
	if assistant.Kind != protocol.MessageToolCall || assistant.Text != markup {
		t.Errorf("recorded assistant row %s/%q, want the markup verbatim beside the structured call", assistant.Kind, assistant.Text)
	}
	if len(assistant.Calls) != 1 || assistant.Calls[0].Name != "deliver" {
		t.Errorf("recorded calls %+v, want the structured deliver call", assistant.Calls)
	}
}
