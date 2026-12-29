package keys

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/types"
)

const piKey = "tk-config-secret-of-pi-wxyz"

func open(t *testing.T, path string) *Store {
	t.Helper()
	s, err := Open(path, []types.KeyInfo{
		{Name: "pi", Priority: 40, Key: piKey, MaxWaitSeconds: 2},
		{Name: "short", Priority: 1, Key: "hunter2"},
		{Name: "empty", Priority: 5},
	}, 7, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestConfigKeys(t *testing.T) {
	s := open(t, filepath.Join(t.TempDir(), "keys.db"))
	if k, ok := s.Lookup(piKey); !ok || k.Name != "pi" || k.Priority != 40 || k.MaxWaitSeconds != 2 {
		t.Errorf("Lookup = %+v, %v", k, ok)
	}
	for _, bad := range []string{"", "nope", hashOf(piKey), hashOf(piKey)[:idLen]} {
		if k, ok := s.Lookup(bad); ok {
			t.Errorf("Lookup(%q) = %+v", bad, k)
		}
	}
	list := s.List()
	if len(list) != 2 || list[0].Suffix != "wxyz" || !list[0].FromConfig {
		t.Fatalf("List = %+v", list)
	}
	if list[1].Suffix != "" {
		t.Errorf("a short secret shows %q of it", list[1].Suffix)
	}
	for _, k := range list {
		if k.Key != "" {
			t.Errorf("List leaks the secret of %s", k.Name)
		}
	}
	if s.AnonymousPriority() != 7 {
		t.Errorf("AnonymousPriority = %d", s.AnonymousPriority())
	}
}

func TestMintedKeysSurviveReopenHashed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys.db")
	s := open(t, path)
	k, err := s.Mint(types.KeyInfo{Name: " tandem ", Priority: 5, MaxWaitSeconds: 600, Upstream: types.UpstreamAllow})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(k.Key, k.Suffix) || len(k.Suffix) != 4 {
		t.Errorf("suffix %q", k.Suffix)
	}
	s.Close()

	s = open(t, path)
	got, ok := s.Lookup(k.Key)
	if !ok || got.Name != "tandem" || got.Priority != 5 || got.MaxWaitSeconds != 600 || got.Upstream != types.UpstreamAllow ||
		got.ID != k.ID || !got.Created.Equal(k.Created) || got.FromConfig {
		t.Errorf("after reopening: %+v, %v", got, ok)
	}
	files, _ := filepath.Glob(path + "*")
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(b, []byte(k.Key)) {
			t.Errorf("%s holds the secret", f)
		}
		if st, _ := os.Stat(f); st.Mode().Perm() != 0o600 {
			t.Errorf("%s has mode %v", f, st.Mode())
		}
	}
}

func TestMintRejects(t *testing.T) {
	s := open(t, filepath.Join(t.TempDir(), "keys.db"))
	for _, k := range []types.KeyInfo{{Name: "  "}, {Name: "a", MaxWaitSeconds: -1}, {Name: "a", MinMaxWaitSeconds: -1}, {Name: "a", Upstream: "maybe"}} {
		if _, err := s.Mint(k); !errors.Is(err, ErrInvalid) {
			t.Errorf("Mint(%+v): %v", k, err)
		}
	}
}

// Revoking ends one key of a name, whether it was minted or is still in the
// config file, also after a restart and for another process at once.
func TestRevokeIsPermanent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys.db")
	s, other := open(t, path), open(t, path)
	old, _ := s.Mint(types.KeyInfo{Name: "pi"})
	replacement, _ := s.Mint(types.KeyInfo{Name: "pi"})
	config, _ := s.Lookup(piKey)
	for _, id := range []string{old.ID, config.ID} {
		if k, err := other.Revoke(id); err != nil || k.Name != "pi" {
			t.Fatalf("Revoke = %+v, %v", k, err)
		}
		if _, err := s.Revoke(id); !errors.Is(err, ErrNotFound) {
			t.Errorf("second Revoke: %v", err)
		}
	}
	for _, id := range []string{"", "pi", replacement.Key} {
		if _, err := s.Revoke(id); !errors.Is(err, ErrNotFound) {
			t.Errorf("Revoke(%q): %v", id, err)
		}
	}
	for name, s := range map[string]*Store{"same": s, "reopened": open(t, path)} {
		if _, ok := s.Lookup(old.Key); ok {
			t.Errorf("%s: revoked minted key works", name)
		}
		if _, ok := s.Lookup(piKey); ok {
			t.Errorf("%s: revoked config key works", name)
		}
		if _, ok := s.Lookup(replacement.Key); !ok {
			t.Errorf("%s: the other key of the name is gone", name)
		}
		if n := len(s.List()); n != 2 {
			t.Errorf("%s: %d keys listed, want 2", name, n)
		}
	}
}

func TestAdminPassword(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys.db")
	s := open(t, path)
	if _, err := s.Login(""); !errors.Is(err, ErrNoPassword) {
		t.Errorf("login before a password is set: %v", err)
	}
	if err := s.SetAdminPassword("elevenchars"); err == nil {
		t.Error("a short password was accepted")
	}
	if ok, err := s.HasAdminPassword(); ok || err != nil {
		t.Errorf("HasAdminPassword = %v, %v", ok, err)
	}
	if err := s.SetAdminPassword("correct horse"); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"", "correct hors", "correct horse "} {
		if _, err := s.Login(bad); !errors.Is(err, ErrWrongPassword) {
			t.Errorf("Login(%q): %v", bad, err)
		}
	}
	a, err := s.Login("correct horse")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := s.Login("correct horse")
	if re := open(t, path); !re.ValidSession(a) {
		t.Error("a session does not survive a restart")
	}
	if err := s.Logout(a); err != nil || s.ValidSession(a) || !s.ValidSession(b) {
		t.Errorf("logout: %v; a valid: %v, b valid: %v", err, s.ValidSession(a), s.ValidSession(b))
	}
	if s.ValidSession("") || s.ValidSession("x") {
		t.Error("made-up session accepted")
	}
	if _, err := s.db.Exec(`UPDATE sessions SET expires = ?`, time.Now().Add(-time.Second).UnixNano()); err != nil {
		t.Fatal(err)
	}
	if s.ValidSession(b) {
		t.Error("expired session accepted")
	}
	c, _ := s.Login("correct horse")
	if err := s.SetAdminPassword("battery staple"); err != nil {
		t.Fatal(err)
	}
	if s.ValidSession(c) {
		t.Error("a session outlives a password change")
	}
}
