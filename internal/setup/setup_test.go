package setup

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/install"
	"github.com/aiguy110/gpu-turnstile/internal/types"
	"github.com/aiguy110/gpu-turnstile/skills"
)

func testEnv(t *testing.T) Env {
	t.Helper()
	home := t.TempDir()
	return Env{
		Home:       home,
		ConfigHome: filepath.Join(home, ".config"),
		DataHome:   filepath.Join(home, ".local", "share"),
		LookPath:   func(string) (string, error) { return "", errors.New("none") },
		HTTP:       http.DefaultClient,
		Now:        func() time.Time { return time.Date(2026, 12, 12, 1, 2, 3, 0, time.UTC) },
	}
}

func bundle(content string) skills.Bundle {
	return skills.NewBundle([]skills.File{{Path: "SKILL.md", SHA256: skills.Sum([]byte(content)), Content: content}})
}

func claude(e Env) Harness { return Harnesses(e.Home)[0] }

func skillFile(e Env) string { return filepath.Join(claude(e).Dir, "turnstile", "SKILL.md") }

func TestInstallSkillLifecycle(t *testing.T) {
	e := testEnv(t)
	h := claude(e)
	v1, v2 := bundle("v1"), bundle("v2")

	if s := e.InstallSkill(h, v1, "http://s"); s.Status != Installed {
		t.Fatalf("fresh: %+v", s)
	}
	if s := e.InstallSkill(h, v1, "http://s"); s.Status != Unchanged {
		t.Fatalf("rerun: %+v", s)
	}
	// An untouched old version is replaced without a backup.
	s := e.InstallSkill(h, v2, "http://s")
	if s.Status != Updated || strings.Contains(s.Detail, "backed up") {
		t.Fatalf("upgrade: %+v", s)
	}
	if b, _ := os.ReadFile(skillFile(e)); string(b) != "v2" {
		t.Fatalf("after upgrade SKILL.md = %q", b)
	}
	if _, err := os.Stat(filepath.Join(e.DataHome, "turnstile", "skill-backups")); err == nil {
		t.Error("backup made for an unmodified skill")
	}
	if leftovers, _ := filepath.Glob(filepath.Join(h.Dir, ".turnstile*")); len(leftovers) != 0 {
		t.Errorf("temp dirs left in the skills dir: %v", leftovers)
	}
}

// Local edits survive an update as a backup outside every skills directory.
func TestInstallSkillBacksUpLocalEdits(t *testing.T) {
	e := testEnv(t)
	h := claude(e)
	e.InstallSkill(h, bundle("v1"), "")
	if err := os.WriteFile(skillFile(e), []byte("my notes"), 0o644); err != nil {
		t.Fatal(err)
	}
	s := e.InstallSkill(h, bundle("v2"), "")
	if s.Status != Updated || !strings.Contains(s.Detail, "backed up") {
		t.Fatalf("%+v", s)
	}
	backup := filepath.Join(e.DataHome, "turnstile", "skill-backups", "claude-code-20261212-010203", "SKILL.md")
	if b, err := os.ReadFile(backup); err != nil || string(b) != "my notes" {
		t.Fatalf("backup = %q, %v", b, err)
	}
	if b, _ := os.ReadFile(skillFile(e)); string(b) != "v2" {
		t.Fatalf("SKILL.md = %q", b)
	}
	// A second edit within the same second gets its own backup.
	os.WriteFile(skillFile(e), []byte("more notes"), 0o644)
	if s := e.InstallSkill(h, bundle("v3"), ""); s.Status != Updated || !strings.HasSuffix(s.Detail, "-2") {
		t.Fatalf("second backup: %+v", s)
	}
}

// A copy that predates manifests and differs from the bundle counts as edited.
func TestInstallSkillUnmanagedCopy(t *testing.T) {
	e := testEnv(t)
	dir := filepath.Dir(skillFile(e))
	os.MkdirAll(dir, 0o755)
	os.WriteFile(skillFile(e), []byte("hand-copied"), 0o644)
	if s := e.InstallSkill(claude(e), bundle("v1"), ""); !strings.Contains(s.Detail, "backed up") {
		t.Fatalf("%+v", s)
	}
	// One identical to the bundle is adopted as is.
	e2 := testEnv(t)
	os.MkdirAll(filepath.Dir(skillFile(e2)), 0o755)
	os.WriteFile(skillFile(e2), []byte("v1"), 0o644)
	if s := e2.InstallSkill(claude(e2), bundle("v1"), ""); s.Status != Updated || strings.Contains(s.Detail, "backed up") {
		t.Fatalf("%+v", s)
	}
}

func TestInstallSkillLeavesSymlinkAlone(t *testing.T) {
	e := testEnv(t)
	h := claude(e)
	checkout := filepath.Join(e.Home, "src", "turnstile")
	os.MkdirAll(checkout, 0o755)
	os.WriteFile(filepath.Join(checkout, "SKILL.md"), []byte("dev"), 0o644)
	os.MkdirAll(h.Dir, 0o755)
	os.Symlink(checkout, filepath.Join(h.Dir, "turnstile"))
	if s := e.InstallSkill(h, bundle("v1"), ""); s.Status != Skipped {
		t.Fatalf("%+v", s)
	}
	if b, _ := os.ReadFile(filepath.Join(checkout, "SKILL.md")); string(b) != "dev" {
		t.Fatalf("checkout modified: %q", b)
	}
}

func TestInstallSkillOnlyDetectedHarnesses(t *testing.T) {
	e := testEnv(t)
	if steps := InstallSkillEverywhere(e, bundle("v1"), ""); len(steps) != 1 || steps[0].Status != Skipped {
		t.Fatalf("no harness: %+v", steps)
	}
	os.MkdirAll(filepath.Join(e.Home, ".pi"), 0o755) // pi without ~/.agents yet
	steps := InstallSkillEverywhere(e, bundle("v1"), "")
	if len(steps) != 1 || steps[0].Target != filepath.Join(e.Home, ".agents", "skills", "turnstile") || steps[0].Status != Installed {
		t.Fatalf("%+v", steps)
	}
}

type keys struct{}

func (keys) Lookup(k string) (types.KeyInfo, bool) {
	return types.KeyInfo{Name: "transcriber", Priority: 30}, k == "good"
}
func (keys) AnonymousPriority() types.Priority                  { return 0 }
func (keys) Mint(string, types.Priority) (types.KeyInfo, error) { return types.KeyInfo{}, nil }
func (keys) List() []types.KeyInfo                              { return nil }
func (keys) Revoke(string) error                                { return nil }

func TestConfigAndKeyCheck(t *testing.T) {
	srv := httptest.NewServer(install.New(keys{}, "v", skills.Site{}, nil))
	defer srv.Close()
	e := testEnv(t)

	steps := e.writeConfig(Options{Server: srv.URL + "/", Key: "good"})
	if steps[0].Status != Installed || steps[1].Status != OK || !strings.Contains(steps[1].Detail, "transcriber") {
		t.Fatalf("%+v", steps)
	}
	st, _ := os.Stat(e.ConfigPath())
	if st.Mode().Perm() != 0o600 {
		t.Errorf("client.yaml mode %v", st.Mode().Perm())
	}
	// A rerun without --key keeps the saved key and doesn't prompt.
	prompted := false
	steps = e.writeConfig(Options{Prompt: func(string) (string, error) { prompted = true; return "", nil }})
	if steps[0].Status != Unchanged || prompted {
		t.Fatalf("rerun: %+v prompted=%v", steps, prompted)
	}
	c, _ := e.LoadConfig()
	if c != (ClientConfig{Server: srv.URL, Key: "good"}) {
		t.Fatalf("config = %+v", c)
	}
	// A key the server doesn't know is a warning, not silent anonymity.
	if steps := e.writeConfig(Options{Key: "bad"}); steps[0].Status != Updated || steps[1].Status != Warning {
		t.Fatalf("bad key: %+v", steps)
	}
}

func TestUpdateSkillFromServer(t *testing.T) {
	srv := httptest.NewServer(install.New(keys{}, "v", skills.Site{Operator: "the ops team"}, nil))
	defer srv.Close()
	e := testEnv(t)
	os.MkdirAll(filepath.Join(e.Home, ".claude"), 0o755)
	Setup(e, Options{Server: srv.URL})
	if b, _ := os.ReadFile(skillFile(e)); !strings.Contains(string(b), "the ops team") {
		t.Fatal("setup did not install the server's rendered skill")
	}
	e.InstallSkill(claude(e), bundle("old"), srv.URL)
	steps := UpdateSkill(e, "")
	if len(steps) != 1 || steps[0].Status != Updated {
		t.Fatalf("%+v", steps)
	}
	if b, _ := os.ReadFile(skillFile(e)); !strings.Contains(string(b), "the ops team") {
		t.Fatal("skill not refreshed to the server's rendered copy")
	}
}

func TestCompletionInstall(t *testing.T) {
	e := testEnv(t)
	e.LookPath = func(name string) (string, error) {
		if name == "bash" {
			return "/bin/bash", nil
		}
		return "", errors.New("none")
	}
	steps := e.installCompletion()
	if len(steps) != 1 || steps[0].Status != Installed {
		t.Fatalf("%+v", steps)
	}
	if steps := e.installCompletion(); steps[0].Status != Unchanged {
		t.Fatalf("rerun: %+v", steps)
	}
}
