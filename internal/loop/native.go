package loop

import (
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"

	"github.com/daedalus-garage/hands/internal/provider"
	"github.com/daedalus-garage/hands/protocol"
)

// Native tool-call salvage: a model sometimes emits a tool call in its
// native training syntax as plain text — the hybrid or malformed shapes a
// serving backend cannot parse — which arrives here as text deltas and
// would settle as a prose-only turn, pushing the markup into recorded
// history where later turns imitate it. When a turn carries no structured
// call, the accumulated text is scanned at turn end for native blocks and
// recoverable ones become real calls. A block converts only when its JSON
// parses (truncated calls are never invented — they stay text and the
// retriable machinery re-drives the turn) and every recovered name is
// among the offered tools; unknown names stay prose and hit the existing
// tool-refusal path.

// nativeBlock is one located native tool-call region: the byte span it
// covers in the turn text and the calls recovered inside it, args set,
// IDs assigned at salvage time.
type nativeBlock struct {
	start, end int
	calls      []protocol.ToolCall
}

// salvageNativeCalls scans text for native tool-call blocks, normalizes
// their arguments, and returns the recovered calls in document order plus
// the text with salvaged spans stripped. Blocks whose JSON is invalid or
// truncated and blocks naming unoffered tools stay in the residual
// byte-for-byte; with no salvage the text is returned untouched.
func salvageNativeCalls(text string, offered func(string) bool) ([]protocol.ToolCall, string) {
	if offered == nil || !nativeSuspect(text) {
		return nil, text
	}
	var blocks []nativeBlock
	for _, scan := range nativeScanners {
		blocks = append(blocks, scan(text)...)
	}
	sort.Slice(blocks, func(i, j int) bool { return blocks[i].start < blocks[j].start })
	return salvageBlocks(text, blocks, offered)
}

// nativeSuspect is the cheap prefilter: every family shape opens with '<'
// or a bracket prefix ("[TOOL_CALLS]", "functools["), so plain prose never
// reaches the scanners.
func nativeSuspect(text string) bool {
	return strings.ContainsAny(text, "<[")
}

// salvageBlocks is the strip/ID-assignment walk: the residual text keeps
// every skipped block byte-for-byte; accepted blocks have their calls
// IDed at salvage time and removed from the text. The numbering is per
// pass; the runner's salvageTurnText re-numbers the recovered calls past
// every native id the session has already recorded, because §5.3's crash
// repair keys answeredness by CallID session-wide.
func salvageBlocks(text string, blocks []nativeBlock, offered func(string) bool) ([]protocol.ToolCall, string) {
	var calls []protocol.ToolCall
	var b strings.Builder
	pos := 0
	for _, blk := range blocks {
		if blk.start < pos || !blockOffered(blk, offered) {
			continue
		}
		b.WriteString(text[pos:blk.start])
		for i := range blk.calls {
			blk.calls[i].ID = fmt.Sprintf("native_%d", len(calls)+1)
			calls = append(calls, blk.calls[i])
		}
		pos = blk.end
	}
	if len(calls) == 0 {
		return nil, text
	}
	b.WriteString(text[pos:])
	return calls, b.String()
}

// blockOffered is the offered-guard: a block converts only when it
// recovered at least one call and every recovered name is among the
// offered tools; anything else stays prose.
func blockOffered(blk nativeBlock, offered func(string) bool) bool {
	if len(blk.calls) == 0 {
		return false
	}
	for _, c := range blk.calls {
		if !offered(c.Name) {
			return false
		}
	}
	return true
}

// nameIn reports whether a name is among the offered tool defs: the
// false-positive guard applied to every recovered native call.
func nameIn(defs []provider.Tool) func(string) bool {
	set := make(map[string]bool, len(defs))
	for _, d := range defs {
		set[d.Name] = true
	}
	return func(name string) bool { return set[name] }
}

// nativeScanners is the family catalog: one locator per family shape,
// each appending fully-parsed blocks — truncated or unparseable regions
// yield nothing and simply stay text.
var nativeScanners = []func(string) []nativeBlock{
	scanFuncTag,   // A1: MiMo/Nemotron <function=NAME>{json}</function>
	scanAntml,     // A2: antml <function_calls><invoke ...>...</invoke></function_calls>
	scanToolCall,  // B1/B4: <tool_call> JSON (Hermes/Qwen) or NAME\n{json} (GLM-4)
	scanBracketed, // B2/B5: [TOOL_CALLS] [...] (Mistral), functools[...] (Phi-4)
	scanPythonTag, // B3: Llama-3.1 <|python_tag|>{...}
	scanDeepSeek,  // C1: DeepSeek-V3 special-token block
	scanKimi,      // C2: Kimi K2 special-token block
}

// Family A1 — the observed killer: an XML-ish function tag with a bare
// args object (name from the tag), the <tool_call> wrapper optional and a
// stray trailing </tool_call> tolerated.
var reFuncTag = regexp.MustCompile(`(?s)(<tool_call>\s*)?<function=([^>]+)>(.*?)</function>`)

// swallowClose rides a stray trailing </tool_call> contamination out past
// the wrapper close, extending the span to cover it.
func swallowClose(text string, end int) int {
	if rest := strings.TrimLeft(text[end:], " \t\r\n"); strings.HasPrefix(rest, "</tool_call>") {
		return end + len(text[end:]) - len(rest) + len("</tool_call>")
	}
	return end
}

func scanFuncTag(text string) []nativeBlock {
	var out []nativeBlock
	for _, loc := range reFuncTag.FindAllStringSubmatchIndex(text, -1) {
		start := loc[0]
		if loc[2] >= 0 {
			start = loc[2] // span opens at the wrapper tag when present
		}
		name := strings.TrimSpace(text[loc[4]:loc[5]])
		pname, args, ok := normalizePayload(text[loc[6]:loc[7]])
		if pname == "" {
			pname = name
		}
		if !ok || pname == "" {
			continue
		}
		out = append(out, nativeBlock{start: start, end: swallowClose(text, loc[1]),
			calls: []protocol.ToolCall{{Name: pname, Args: args}}})
	}
	return out
}

// Family A2 — antml/Claude-traced invoke blocks: parameter values are raw
// strings and the args are the parameter map. The block salvages only as
// a whole: a truncated invoke or parameter anywhere keeps the block prose.
var (
	reAntmlBlock  = regexp.MustCompile(`(?s)<function_calls>(.*?)</function_calls>`)
	reAntmlInvoke = regexp.MustCompile(`(?s)<invoke name="([^"]+)">(.*?)</invoke>`)
	reAntmlParam  = regexp.MustCompile(`(?s)<parameter key="([^"]+)">(.*?)</parameter>`)
)

func scanAntml(text string) []nativeBlock {
	var out []nativeBlock
	for _, loc := range reAntmlBlock.FindAllStringSubmatchIndex(text, -1) {
		body := text[loc[2]:loc[3]]
		invokes := reAntmlInvoke.FindAllStringSubmatchIndex(body, -1)
		// A dangling <invoke or <parameter without its close marks a
		// truncated block: the tag count exceeds the matched pairs.
		if len(invokes) == 0 || len(invokes) != strings.Count(body, "<invoke") {
			continue
		}
		var calls []protocol.ToolCall
		good := true
		for _, inv := range invokes {
			name := strings.TrimSpace(body[inv[2]:inv[3]])
			tc, ok := antmlInvoke(name, body[inv[4]:inv[5]])
			if !ok {
				good = false
				break
			}
			calls = append(calls, tc)
		}
		if !good || len(calls) == 0 {
			continue
		}
		out = append(out, nativeBlock{start: loc[0], end: loc[1], calls: calls})
	}
	return out
}

// antmlInvoke parses one invoke body into a call: parameter values are
// raw strings and the args are the parameter map; a dangling <parameter
// without its close (tag count exceeds matched pairs) fails the invoke.
func antmlInvoke(name, body string) (protocol.ToolCall, bool) {
	params := reAntmlParam.FindAllStringSubmatchIndex(body, -1)
	if len(params) != strings.Count(body, "<parameter") {
		return protocol.ToolCall{}, false
	}
	args := make(map[string]string, len(params))
	for _, p := range params {
		args[strings.TrimSpace(body[p[2]:p[3]])] = body[p[4]:p[5]]
	}
	raw, _ := json.Marshal(args)
	return protocol.ToolCall{Name: name, Args: raw}, true
}

// Families B1 and B4 share the <tool_call> wrapper: Hermes/Qwen carries a
// JSON wrapper object, GLM-4 a bare name line ahead of a bare args object.
var reToolCall = regexp.MustCompile(`(?s)<tool_call>(.*?)</tool_call>`)

// junkTail reports whether the bytes after the args object — before the
// wrapper close — hold anything but bare whitespace or a closing code
// fence; other junk means the block is not a tool call.
func junkTail(tail string) bool {
	tail = strings.TrimSpace(tail)
	return tail != "" && !strings.HasPrefix(tail, "```")
}

func scanToolCall(text string) []nativeBlock {
	var out []nativeBlock
	for _, loc := range reToolCall.FindAllStringSubmatchIndex(text, -1) {
		content := text[loc[2]:loc[3]]
		i := strings.IndexByte(content, '{')
		if i < 0 {
			continue
		}
		end, ok := jsonSpan(content, i)
		if !ok || junkTail(content[end:]) {
			continue
		}
		name, args, ok := normalizePayload(content[i:end])
		if name == "" {
			name = fenceTrim(content[:i])
		}
		if !ok || name == "" {
			continue
		}
		out = append(out, nativeBlock{start: loc[0], end: swallowClose(text, loc[1]),
			calls: []protocol.ToolCall{{Name: name, Args: args}}})
	}
	return out
}

// Families B2 and B5 bracket an array of wrapper objects behind a fixed
// prefix; every element must carry its own name.
var (
	reMistral = regexp.MustCompile(`\[TOOL_CALLS\]`)
	rePhi     = regexp.MustCompile(`functools`)
)

func scanBracketed(text string) []nativeBlock {
	var out []nativeBlock
	out = append(out, bracketArray(text, reMistral)...)
	out = append(out, bracketArray(text, rePhi)...)
	return out
}

func bracketArray(text string, prefix *regexp.Regexp) []nativeBlock {
	var out []nativeBlock
	for _, loc := range prefix.FindAllStringIndex(text, -1) {
		rest := strings.TrimLeft(text[loc[1]:], " \t\r\n")
		if !strings.HasPrefix(rest, "[") {
			continue
		}
		i := loc[1] + (len(text[loc[1]:]) - len(rest))
		end, ok := jsonSpan(text, i)
		if !ok {
			continue
		}
		var elems []json.RawMessage
		if err := json.Unmarshal([]byte(text[i:end]), &elems); err != nil {
			continue
		}
		calls, good := bracketCalls(elems)
		if !good {
			continue
		}
		out = append(out, nativeBlock{start: loc[0], end: end, calls: calls})
	}
	return out
}

// bracketCalls normalizes a bracketed array's wrapper objects into calls;
// every element must carry its own name or the array stays prose.
func bracketCalls(elems []json.RawMessage) ([]protocol.ToolCall, bool) {
	var calls []protocol.ToolCall
	for _, el := range elems {
		name, args, ok := normalizePayload(string(el))
		if !ok || name == "" {
			return nil, false
		}
		calls = append(calls, protocol.ToolCall{Name: name, Args: args})
	}
	return calls, len(calls) > 0
}

// Family B3 — Llama-3.1: the python tag ahead of a wrapper object.
var rePythonTag = regexp.MustCompile(`<\|python_tag\|>`)

func scanPythonTag(text string) []nativeBlock {
	var out []nativeBlock
	for _, loc := range rePythonTag.FindAllStringIndex(text, -1) {
		rest := strings.TrimLeft(text[loc[1]:], " \t\r\n")
		if !strings.HasPrefix(rest, "{") {
			continue
		}
		i := loc[1] + (len(text[loc[1]:]) - len(rest))
		end, ok := jsonSpan(text, i)
		if !ok {
			continue
		}
		name, args, ok := normalizePayload(text[i:end])
		if !ok || name == "" {
			continue
		}
		out = append(out, nativeBlock{start: loc[0], end: end,
			calls: []protocol.ToolCall{{Name: name, Args: args}}})
	}
	return out
}

// Family C1 — DeepSeek-V3 special tokens; per-call layout is
// function<sep>NAME followed by the args, fenced or bare.
var (
	reDSSection = regexp.MustCompile(`(?s)<｜tool▁calls▁begin｜>(.*?)<｜tool▁calls▁end｜>`)
	reDSCall    = regexp.MustCompile(`(?s)<｜tool▁call▁begin｜>(.*?)<｜tool▁call▁end｜>`)
	dsSep       = "<｜tool▁sep｜>"
)

func scanDeepSeek(text string) []nativeBlock {
	return tokenSection(text, reDSSection, reDSCall, "<｜tool▁call▁begin｜>", scanDeepSeekCall)
}

func scanDeepSeekCall(body string) (protocol.ToolCall, bool) {
	sep := strings.Index(body, dsSep)
	if sep < 0 {
		return protocol.ToolCall{}, false
	}
	rest := body[sep+len(dsSep):]
	name, payload := rest, ""
	if nl := strings.IndexAny(rest, "\r\n"); nl >= 0 {
		name, payload = rest[:nl], rest[nl+1:]
	}
	pname, args, ok := normalizePayload(fenceJSON(payload))
	if pname == "" {
		pname = strings.TrimSpace(name)
	}
	if !ok || pname == "" {
		return protocol.ToolCall{}, false
	}
	return protocol.ToolCall{Name: pname, Args: args}, true
}

// Family C2 — Kimi K2 special tokens; per-call layout is
// functions.NAME:1<arg-begin> followed by the args object.
var (
	reKimiSection = regexp.MustCompile(`(?s)<\|tool_calls_section_begin\|>(.*?)<\|tool_calls_section_end\|>`)
	reKimiCall    = regexp.MustCompile(`(?s)<\|tool_call_begin\|>(.*?)<\|tool_call_end\|>`)
	reKimiName    = regexp.MustCompile(`functions\.([^:<|]+):\d+`)
	kimiArg       = "<|tool_call_argument_begin|>"
)

func scanKimi(text string) []nativeBlock {
	return tokenSection(text, reKimiSection, reKimiCall, "<|tool_call_begin|>", scanKimiCall)
}

func scanKimiCall(body string) (protocol.ToolCall, bool) {
	m := reKimiName.FindStringSubmatchIndex(body)
	ai := strings.Index(body, kimiArg)
	if m == nil || ai < 0 {
		return protocol.ToolCall{}, false
	}
	name := strings.TrimSpace(body[m[2]:m[3]])
	payload := fenceJSON(body[ai+len(kimiArg):])
	end, ok := jsonSpan(payload, 0)
	if !ok {
		return protocol.ToolCall{}, false
	}
	pname, args, ok := normalizePayload(payload[:end])
	if pname == "" {
		pname = name
	}
	if !ok || pname == "" {
		return protocol.ToolCall{}, false
	}
	return protocol.ToolCall{Name: pname, Args: args}, true
}

// tokenSection folds the shared C-family shape: a wrapped section whose
// per-call sub-blocks are parsed one by one; a truncated call anywhere
// (tag count exceeds matched pairs) keeps the whole section prose.
func tokenSection(text string, section, call *regexp.Regexp, open string, parse func(string) (protocol.ToolCall, bool)) []nativeBlock {
	var out []nativeBlock
	for _, loc := range section.FindAllStringSubmatchIndex(text, -1) {
		body := text[loc[2]:loc[3]]
		calls := call.FindAllStringSubmatchIndex(body, -1)
		if len(calls) == 0 || len(calls) != strings.Count(body, open) {
			continue
		}
		var recovered []protocol.ToolCall
		good := true
		for _, c := range calls {
			tc, ok := parse(body[c[2]:c[3]])
			if !ok {
				good = false
				break
			}
			recovered = append(recovered, tc)
		}
		if !good {
			continue
		}
		out = append(out, nativeBlock{start: loc[0], end: loc[1], calls: recovered})
	}
	return out
}

// fenceJSON strips a ```json (or bare ```) fence around an args payload,
// tolerating its absence.
func fenceJSON(body string) string {
	s := strings.TrimSpace(body)
	if !strings.HasPrefix(s, "```") {
		return s
	}
	nl := strings.IndexByte(s, '\n')
	if nl < 0 {
		return ""
	}
	s = s[nl+1:]
	if i := strings.LastIndex(s, "```"); i >= 0 {
		s = s[:i]
	}
	return strings.TrimSpace(s)
}

// fenceTrim trims a trailing code-fence line off a name prefix that sits
// ahead of a fenced args payload (GLM-4 variant).
func fenceTrim(prefix string) string {
	s := strings.TrimSpace(prefix)
	if i := strings.LastIndexByte(s, '\n'); i >= 0 && strings.HasPrefix(s[i+1:], "```") {
		return strings.TrimSpace(s[:i])
	}
	return s
}

// normalizePayload is the family D argument normalizer: the payload must
// be a JSON object, either a wrapper carrying "name" plus "arguments" or
// "parameters" (each accepted as a JSON object or a JSON string holding
// one) or a bare arguments object. It returns the call name ("" when the
// payload carries none — the caller falls back to its own tag/prefix
// name) and the args; invalid or truncated JSON fails.
func normalizePayload(payload string) (name string, args json.RawMessage, ok bool) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal([]byte(payload), &obj); err != nil {
		return "", nil, false
	}
	raw, has := obj["name"]
	if !has {
		return "", json.RawMessage(payload), true
	}
	if name, ok = wrapperName(raw); !ok {
		return "", nil, false
	}
	argRaw, has := obj["arguments"]
	if !has {
		argRaw, has = obj["parameters"]
	}
	if !has {
		return name, json.RawMessage("{}"), true
	}
	if args, ok = wrapperArgs(argRaw); !ok {
		return "", nil, false
	}
	return name, args, true
}

// wrapperName extracts the call name from a wrapper's "name" field: a
// JSON string that must not be empty.
func wrapperName(raw json.RawMessage) (string, bool) {
	var name string
	if err := json.Unmarshal(raw, &name); err != nil || name == "" {
		return "", false
	}
	return name, true
}

// wrapperArgs normalizes a wrapper's arguments/parameters field, accepted
// as a JSON object or a JSON string holding one; an empty payload is the
// empty object.
func wrapperArgs(argRaw json.RawMessage) (json.RawMessage, bool) {
	var s string
	if err := json.Unmarshal(argRaw, &s); err == nil {
		argRaw = json.RawMessage(s)
	}
	if strings.TrimSpace(string(argRaw)) == "" {
		argRaw = json.RawMessage("{}")
	}
	var check map[string]json.RawMessage
	if err := json.Unmarshal(argRaw, &check); err != nil {
		return nil, false
	}
	return argRaw, true
}

// jsonSpan returns the extent of the balanced JSON value opening at
// s[start] ('{' or '['), tracking strings and escapes; ok is false when
// the value never closes — a truncated call is not salvaged.
func jsonSpan(s string, start int) (end int, ok bool) {
	depth := 0
	for i := start; i < len(s); i++ {
		switch c := s[i]; {
		case c == '"':
			j := skipString(s, i)
			if j < 0 {
				return -1, false
			}
			i = j - 1 // the loop's post statement re-advances past the close
		case c == '{', c == '[':
			depth++
		case c == '}', c == ']':
			depth--
			if depth == 0 {
				return i + 1, true
			}
		}
	}
	return -1, false
}

// skipString advances past a JSON string body: s[i] is the opening quote;
// it returns the index just past the closing quote, or -1 when the string
// never closes.
func skipString(s string, i int) int {
	for i++; i < len(s); i++ {
		switch s[i] {
		case '\\':
			i++
		case '"':
			return i + 1
		}
	}
	return -1
}
