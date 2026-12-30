package nodes

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/tunnel"
)

func TestInviteAndJoin(t *testing.T) {
	h, c := newTestHandler(t, filepath.Join(t.TempDir(), "nodes.db"))
	c.t = time.Now()
	invite := func(name string) string {
		t.Helper()
		token, err := h.reg.Invite(name, c.t.Add(time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	refused := func(what, token, id string) {
		t.Helper()
		if _, err := h.Join(token, id); !errors.Is(err, tunnel.ErrBadInvite) {
			t.Errorf("%s: %v, want ErrBadInvite", what, err)
		}
	}
	nodeOf := func(id string) string {
		t.Helper()
		name, ok, err := h.NodeOfKey(id)
		if err != nil || !ok {
			return ""
		}
		return name
	}

	refused("unknown token", "guess", "key-1")
	first := invite("desk")
	token := invite("desk")
	refused("replaced invite", first, "key-1")
	want := tunnel.JoinReply{Node: "desk", Token: "desk-token"}
	for range 2 { // the first answer may have been lost
		if got, err := h.Join(token, "key-1"); err != nil || got != want {
			t.Fatalf("join = %+v, %v", got, err)
		}
	}
	refused("used invite", token, "key-2")
	if got := nodeOf("key-1"); got != "desk" {
		t.Errorf("key-1 is %q", got)
	}

	// A new key replaces the old one.
	if _, err := h.Join(invite("desk"), "key-2"); err != nil {
		t.Fatal(err)
	}
	if a, b := nodeOf("key-1"), nodeOf("key-2"); a != "" || b != "desk" {
		t.Errorf("after replacing: key-1 is %q, key-2 is %q", a, b)
	}

	refused("key already bound to another node", invite("laptop"), "key-2")
	if got := nodeOf("key-2"); got != "desk" {
		t.Errorf("key-2 is %q, want desk", got)
	}

	open := invite("desk")
	if existed, err := h.reg.RevokeKey("desk"); err != nil || !existed {
		t.Errorf("revoke = %v, %v", existed, err)
	}
	refused("invite of a revoked node", open, "key-2")
	if got := nodeOf("key-2"); got != "" {
		t.Errorf("revoked key is %q", got)
	}
	if existed, err := h.reg.RevokeKey("desk"); err != nil || existed {
		t.Errorf("second revoke = %v, %v", existed, err)
	}

	late := invite("desk")
	c.t = c.t.Add(time.Hour)
	refused("expired invite", late, "key-3")
	c.t = c.t.Add(-time.Hour)

	// The config no longer lists the node.
	if _, err := h.Join(invite("desk"), "key-3"); err != nil {
		t.Fatal(err)
	}
	delete(h.tokens, "desk")
	if got := nodeOf("key-3"); got != "" {
		t.Errorf("key of a removed node is %q", got)
	}
}
