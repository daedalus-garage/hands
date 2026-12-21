package tools_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/daedalus-garage/hands/internal/tools"
)

// The task tool (spec 002, §6 step 2): the parent's one door to a child
// round. Exercised through its exported face over a stub TaskFunc — the
// tool's own contract is argument validation (single and parallel forms),
// result composition, the 50 KB cap, and error mapping; the child-loop
// side lives in internal/subagents.

// taskCap is the size cap on the child text surfaced to the parent
// (spec 002 §3, Q6) — pinned here as the contract, mirrored by taskTextCap.
const taskCap = 50 << 10

// taskMaxDelegates is the bound on one call's parallel fan-out — pinned
// here as the contract, mirrored by taskMaxDelegates.
const taskMaxDelegates = 8

func rosterOf(names ...string) []tools.Subagent {
	out := make([]tools.Subagent, len(names))
	for i, n := range names {
		out[i] = tools.Subagent{Name: n, Description: "the " + n + " job"}
	}
	return out
}

// The teaching description is generated from the roster: the model only
// ever sees names that can run, and the schema teaches both call forms —
// the single {name, prompt} and the tasks array, capped at 8.
func TestTaskDescribesRoster(t *testing.T) {
	tool := tools.NewTask(func(context.Context, []tools.TaskSpec) ([]tools.TaskResult, error) {
		return nil, nil
	}, rosterOf("scout", "worker"))

	name, raw := tool.Def()
	if name != "task" {
		t.Fatalf("tool name is %q, want task", name)
	}
	var schema struct {
		Description string `json:"description"`
		Type        string `json:"type"`
		Properties  struct {
			Name   json.RawMessage `json:"name"`
			Prompt json.RawMessage `json:"prompt"`
			Tasks  struct {
				Type     string `json:"type"`
				MaxItems int    `json:"maxItems"`
				Items    struct {
					Required []string `json:"required"`
				} `json:"items"`
			} `json:"tasks"`
		} `json:"properties"`
	}
	if err := json.Unmarshal(raw, &schema); err != nil {
		t.Fatalf("schema is not valid JSON: %v", err)
	}
	if schema.Type != "object" {
		t.Errorf("schema type is %q, want object", schema.Type)
	}
	if schema.Properties.Name == nil || schema.Properties.Prompt == nil {
		t.Error("schema properties lack the single-call form (name, prompt)")
	}
	if schema.Properties.Tasks.Type != "array" || schema.Properties.Tasks.MaxItems != taskMaxDelegates {
		t.Errorf("tasks schema is %q (maxItems %d), want an array capped at %d",
			schema.Properties.Tasks.Type, schema.Properties.Tasks.MaxItems, taskMaxDelegates)
	}
	if got := schema.Properties.Tasks.Items.Required; len(got) != 2 || got[0] != "name" || got[1] != "prompt" {
		t.Errorf("tasks items required is %v, want [name prompt]", got)
	}
	for _, s := range rosterOf("scout", "worker") {
		line := "- " + s.Name + ": " + s.Description
		if !strings.Contains(schema.Description, line) {
			t.Errorf("description lacks the roster line %q:\n%s", line, schema.Description)
		}
	}
	if !strings.Contains(schema.Description, "own fresh context") {
		t.Error("description does not teach that the child sees nothing of the conversation")
	}
	if !strings.Contains(schema.Description, "tasks") || !strings.Contains(schema.Description, "in request order") {
		t.Errorf("description does not teach the parallel form:\n%s", schema.Description)
	}
}

func TestTaskValidatesArguments(t *testing.T) {
	ran := false
	tool := tools.NewTask(func(_ context.Context, specs []tools.TaskSpec) ([]tools.TaskResult, error) {
		ran = true
		out := make([]tools.TaskResult, len(specs))
		return out, nil
	}, rosterOf("scout"))

	nine := `[` + `{"name": "scout", "prompt": "go"},` + strings.Repeat(`{"name": "scout", "prompt": "go"},`, 7) + `{"name": "scout", "prompt": "go"}]`

	tests := []struct {
		name string
		args string
		want string
	}{
		{"missing name", `{}`, "name is required"},
		{"blank name", `{"name": "  ", "prompt": "go"}`, "name is required"},
		{"missing prompt", `{"name": "scout"}`, "prompt is required"},
		{"blank prompt", `{"name": "scout", "prompt": " \t "}`, "prompt is required"},
		{"malformed JSON", `{nope`, "arguments must be a JSON object"},
		{"both forms", `{"name": "scout", "prompt": "go", "tasks": [{"name": "scout", "prompt": "go"}]}`, "not both"},
		{"empty tasks", `{"tasks": []}`, "tasks is empty"},
		{"over the delegate cap", `{"tasks": ` + nine + `}`, "at most 8"},
		{"entry without name", `{"tasks": [{"name": "scout", "prompt": "go"}, {"prompt": "go"}]}`, "tasks[1]: name is required"},
		{"entry without prompt", `{"tasks": [{"name": "scout", "prompt": "go"}, {"name": "scout", "prompt": "  "}]}`, "tasks[1]: prompt is required"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := call(t, tool, tt.args); !strings.Contains(got, tt.want) {
				t.Fatalf("result %q does not name the problem (%q)", got, tt.want)
			}
		})
	}
	if ran {
		t.Error("the TaskFunc ran on an invalid call, want refusal before spawn")
	}
}

// The single-call form's result composition: the child's final text plus
// the usage line, a child failure riding its own TaskResult, and a
// TaskFunc-level failure mapped into the plain-language error vocabulary
// (§2.3).
func TestTaskComposesResult(t *testing.T) {
	tests := []struct {
		name string
		res  tools.TaskResult
		err  error
		want string
	}{
		{
			name: "text with usage",
			res:  tools.TaskResult{Text: "the answer", Usage: "5 in / 2 out tokens"},
			want: "the answer\n\n[subagent usage: 5 in / 2 out tokens]",
		},
		{
			name: "text without usage",
			res:  tools.TaskResult{Text: "bare"},
			want: "bare",
		},
		{
			name: "failed child",
			res:  tools.TaskResult{Err: errors.New("the child died mid-round")},
			want: `error: subagent "scout" failed: the child died mid-round`,
		},
		{
			name: "failed child keeps its spent usage",
			res:  tools.TaskResult{Usage: "9 in / 3 out tokens", Err: errors.New("overloaded")},
			want: "error: subagent \"scout\" failed: overloaded\n\n[subagent usage: 9 in / 3 out tokens]",
		},
		{
			name: "task call failure",
			err:  errors.New("the fan-out died"),
			want: "error: task call failed: the fan-out died",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tool := tools.NewTask(func(_ context.Context, specs []tools.TaskSpec) ([]tools.TaskResult, error) {
				if len(specs) != 1 || specs[0].Name != "scout" || specs[0].Prompt != "the whole task" {
					t.Errorf("TaskFunc got %+v, want the call's name and prompt verbatim", specs)
				}
				if tt.err != nil {
					return nil, tt.err
				}
				return []tools.TaskResult{tt.res}, nil
			}, rosterOf("scout"))
			if got := call(t, tool, `{"name": "scout", "prompt": "the whole task"}`); got != tt.want {
				t.Fatalf("result is %q, want %q", got, tt.want)
			}
		})
	}
}

// The parallel form: the specs ride to the TaskFunc verbatim in request
// order and the result renders one section per task, in request order —
// a failed child is its own error section (with whatever usage it spent)
// while its siblings' results survive.
func TestTaskRendersParallelSections(t *testing.T) {
	tool := tools.NewTask(func(_ context.Context, specs []tools.TaskSpec) ([]tools.TaskResult, error) {
		if len(specs) != 3 {
			t.Fatalf("TaskFunc got %d specs, want 3", len(specs))
		}
		want := []tools.TaskSpec{
			{Name: "scout", Prompt: "map it"},
			{Name: "worker", Prompt: "fix it"},
			{Name: "scout", Prompt: "verify it"},
		}
		for i := range want {
			if specs[i] != want[i] {
				t.Errorf("spec %d is %+v, want %+v", i, specs[i], want[i])
			}
		}
		return []tools.TaskResult{
			{Text: "the map", Usage: "5 in / 2 out tokens"},
			{Usage: "9 in / 1 out tokens", Err: errors.New("child wedged")},
			{Text: "verified"},
		}, nil
	}, rosterOf("scout", "worker"))

	got := call(t, tool, `{"tasks": [
		{"name": "scout", "prompt": "map it"},
		{"name": "worker", "prompt": "fix it"},
		{"name": "scout", "prompt": "verify it"}
	]}`)
	want := strings.Join([]string{
		"== task 1: scout ==\nthe map\n\n[subagent usage: 5 in / 2 out tokens]",
		`== task 2: worker ==` + "\n" + `error: subagent "worker" failed: child wedged` + "\n\n[subagent usage: 9 in / 1 out tokens]",
		"== task 3: scout ==\nverified",
	}, "\n\n")
	if got != want {
		t.Fatalf("parallel result is %q, want %q", got, want)
	}
}

// The TaskFunc contract: exactly one result per spec, in the request's
// order — a misshapen return is an error naming the mismatch, never a
// silent misrendering.
func TestTaskRefusesResultCountMismatch(t *testing.T) {
	tool := tools.NewTask(func(context.Context, []tools.TaskSpec) ([]tools.TaskResult, error) {
		return []tools.TaskResult{{Text: "one"}, {Text: "two"}, {Text: "three"}}, nil
	}, rosterOf("scout"))
	if got := call(t, tool, `{"tasks": [{"name": "scout", "prompt": "a"}, {"name": "scout", "prompt": "b"}]}`); !strings.Contains(got, "returned 3 results for 2 tasks") {
		t.Fatalf("result %q does not name the count mismatch", got)
	}
}

// The cap (Q6): a runaway child cannot blow the parent's window — the
// oversized text is cut at the cap with the truncation named, and text
// under the cap rides whole.
func TestTaskCapsOversizedResult(t *testing.T) {
	tests := []struct {
		name string
		size int
		cut  bool
	}{
		{"under the cap", 1024, false},
		{"over the cap", taskCap + 4096, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tool := tools.NewTask(func(context.Context, []tools.TaskSpec) ([]tools.TaskResult, error) {
				return []tools.TaskResult{{
					Text:  strings.Repeat("a", tt.size),
					Usage: "1 in / 1 out tokens",
				}}, nil
			}, rosterOf("scout"))
			got := call(t, tool, `{"name": "scout", "prompt": "recite"}`)
			if marker := "[truncated at the result cap"; strings.Contains(got, marker) != tt.cut {
				t.Fatalf("truncation marker present is %v, want %v", strings.Contains(got, marker), tt.cut)
			}
			if idx := strings.Index(got, "\n[truncated"); tt.cut {
				if idx != taskCap {
					t.Fatalf("text was cut at %d bytes, want the %d cap", idx, taskCap)
				}
			} else if idx != -1 {
				t.Fatalf("uncapped result contains %q", "\n[truncated")
			}
			if !strings.HasSuffix(got, "[subagent usage: 1 in / 1 out tokens]") {
				t.Errorf("result lost the usage line past the cap (len %d, cut %v)", len(got), tt.cut)
			}
		})
	}
}
