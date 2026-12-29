package proxy

import "testing"

// A rewritten body keeps the order of keys the model reads, and values the
// operator did not touch byte for byte.
func TestRewriteBodyKeepsOrder(t *testing.T) {
	inject := []map[string]any{nil, {"opts": map[string]any{"b": 1, "new": map[any]any{"x": true}}, "added": "a"}}
	for _, c := range []struct{ in, want string }{
		{`{"state":{"z":"1","a":"2"},"model":"v","questions":{"q":{"type":"choice","criteria":{"yes":null,"no":"<n>","maybe":""}}},"seed":12345678901234567890}`,
			`{"state":{"z":"1","a":"2"},"model":"m","questions":{"q":{"type":"choice","criteria":{"yes":null,"no":"<n>","maybe":""}}},"seed":12345678901234567890,"added":"a","opts":{"b":1,"new":{"x":true}}}`},
		{` { "opts" : {"z":1, "b":{"c":2}, "a":3} , "models":["x"], "model":"v" } `,
			`{"opts":{"z":1,"b":1,"a":3,"new":{"x":true}},"model":"m","added":"a"}`},
		// A repeated key cannot smuggle a second value past the rewrite.
		{`{"model":"v","opts":null,"model":"other"}`, `{"model":"m","opts":{"b":1,"new":{"x":true}},"added":"a"}`},
	} {
		got, err := rewriteBody([]byte(c.in), "m", inject, "models")
		if err != nil || string(got) != c.want {
			t.Errorf("%s\n got %s (%v)\nwant %s", c.in, got, err, c.want)
		}
	}
	for _, bad := range []string{`[]`, `{"a":1`, `null`} {
		if got, err := rewriteBody([]byte(bad), "m", nil); err == nil {
			t.Errorf("%s: got %s, want an error", bad, got)
		}
	}
}
