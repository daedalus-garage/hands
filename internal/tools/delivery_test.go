package tools_test

import (
	"encoding/json"
	"fmt"
	"reflect"
	"testing"

	"github.com/daedalus-garage/hands/internal/tools"
	"github.com/daedalus-garage/hands/protocol"
)

// The delivery tool (§2.3, §2.5): one call carrying the round's structured
// output. It accepts the three argument shapes models actually produce and
// normalizes them to the payload; structural validation is the loop's
// business, never the tool's.

var deliverySpecForSet = protocol.DeliverySpec{}

func TestDeliveryAcceptsPayloadObject(t *testing.T) {
	set, err := tools.New(t.TempDir(), deliverySpecForSet)
	if err != nil {
		t.Fatal(err)
	}
	del := set.Delivery
	if _, ok := del.Payload(); ok {
		t.Fatal("Payload reported a delivery before any call")
	}
	args := `{"answer": 42, "why": "because"}`
	got := call(t, del, args)
	want := fmt.Sprintf("delivered — %d bytes of JSON; the round closes", len(args))
	if got != want {
		t.Errorf("delivery result = %q, want %q", got, want)
	}
	payload, ok := del.Payload()
	if !ok {
		t.Fatal("Payload reported no delivery after the call")
	}
	var v map[string]any
	if err := json.Unmarshal(payload, &v); err != nil {
		t.Fatalf("payload %s is not JSON: %v", payload, err)
	}
	if v["answer"] != float64(42) {
		t.Errorf("payload = %s, want the object passed through", payload)
	}
}

func TestDeliveryUnwrapsJSONInString(t *testing.T) {
	tests := []struct {
		name string
		args string
		want string // the payload bytes after normalization
	}{
		{"single-field object wrapping JSON", `{"payload": "{\"a\": 1}"}`, `{"a": 1}`},
		{"bare JSON string", `"{\"b\": 2}"`, `{"b": 2}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			set, err := tools.New(t.TempDir(), deliverySpecForSet)
			if err != nil {
				t.Fatal(err)
			}
			call(t, set.Delivery, tt.args)
			payload, ok := set.Delivery.Payload()
			if !ok {
				t.Fatal("no delivery recorded")
			}
			if string(payload) != tt.want {
				t.Errorf("payload = %s, want %s", payload, tt.want)
			}
		})
	}
}

func TestDeliveryPassesOtherShapesThrough(t *testing.T) {
	tests := []struct {
		name string
		args string
	}{
		{"array payload", `[1, 2, 3]`},
		{"bare number", `42`},
		{"plain string is a string payload", `"just text"`},
		{"multi-field object is not unwrapped", `{"note": "{\"x\": 1}", "extra": true}`},
		{"single string field not holding JSON", `{"note": "hello"}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			set, err := tools.New(t.TempDir(), deliverySpecForSet)
			if err != nil {
				t.Fatal(err)
			}
			call(t, set.Delivery, tt.args)
			payload, ok := set.Delivery.Payload()
			if !ok {
				t.Fatal("no delivery recorded")
			}
			var got, want any
			if err := json.Unmarshal(payload, &got); err != nil {
				t.Fatalf("payload %s is not JSON: %v", payload, err)
			}
			if err := json.Unmarshal([]byte(tt.args), &want); err != nil {
				t.Fatalf("test args %s are not JSON: %v", tt.args, err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("payload = %s, want the arguments passed through (%s)", payload, tt.args)
			}
		})
	}
}

func TestDeliveryRejectsNonJSON(t *testing.T) {
	set, err := tools.New(t.TempDir(), deliverySpecForSet)
	if err != nil {
		t.Fatal(err)
	}
	got := call(t, set.Delivery, `{"a":`)
	want := "error: the delivery arguments are not valid JSON"
	if len(got) < len(want) || got[:len(want)] != want {
		t.Errorf("malformed delivery result = %q, want prefix %q", got, want)
	}
	if _, ok := set.Delivery.Payload(); ok {
		t.Error("a refused delivery still recorded a payload")
	}
}

func TestDeliverySecondCallReplacesPayload(t *testing.T) {
	set, err := tools.New(t.TempDir(), deliverySpecForSet)
	if err != nil {
		t.Fatal(err)
	}
	call(t, set.Delivery, `{"n": 1}`)
	call(t, set.Delivery, `{"n": 2}`)
	payload, _ := set.Delivery.Payload()
	var v struct {
		N int `json:"n"`
	}
	if err := json.Unmarshal(payload, &v); err != nil || v.N != 2 {
		t.Errorf("payload after two deliveries = %s (n=%d, err=%v), want the latest", payload, v.N, err)
	}
}

func TestDeliveryDefDefaultSchema(t *testing.T) {
	set, err := tools.New(t.TempDir(), deliverySpecForSet)
	if err != nil {
		t.Fatal(err)
	}
	name, schema := set.Delivery.Def()
	if name != "deliver" {
		t.Errorf("default delivery name = %q, want %q", name, tools.DeliveryName)
	}
	if string(schema) != `{"type": "object"}` {
		t.Errorf("default delivery schema = %s, want the minimal object schema", schema)
	}
}

// The optional `content` passthrough field: a non-empty content is the
// deliverable itself and rides the payload verbatim; an absent one leaves
// the payload untouched; a present-but-empty one is treated as absent —
// it supplies no deliverable, so normalization drops the field rather
// than let the payload claim one.
func TestNormalizeDeliveryContent(t *testing.T) {
	tests := []struct {
		name string
		args string
		want string // the payload bytes after normalization
	}{
		{"content present", `{"summary": "did the thing", "content": "the full deliverable text"}`, `{"summary": "did the thing", "content": "the full deliverable text"}`},
		{"content absent", `{"summary": "did the thing"}`, `{"summary": "did the thing"}`},
		{"content present but empty is dropped", `{"summary": "did the thing", "content": ""}`, `{"summary":"did the thing"}`},
		{"empty content alongside other fields", `{"a": 1, "content": "", "b": 2}`, `{"a":1,"b":2}`},
		{"non-string content is the model's data", `{"content": 42}`, `{"content": 42}`},
		{"empty content inside the wrapped shape", `{"payload": "{\"summary\": \"s\", \"content\": \"\"}"}`, `{"summary":"s"}`},
		{"dropping content keeps big numbers exact", `{"content": "", "big": 12345678901234567890, "id": 9007199254740993}`, `{"big":12345678901234567890,"id":9007199254740993}`},
		{"untouched payload with big numbers rides byte-verbatim", `{"id": 9007199254740993, "content": "kept"}`, `{"id": 9007199254740993, "content": "kept"}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tools.NormalizeDelivery(json.RawMessage(tt.args))
			if err != nil {
				t.Fatalf("NormalizeDelivery(%s): %v", tt.args, err)
			}
			if string(got) != tt.want {
				t.Errorf("payload = %s, want %s", got, tt.want)
			}
		})
	}
}
