package install

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/aiguy110/gpu-turnstile/internal/types"
	"github.com/aiguy110/gpu-turnstile/skills"
)

type fakeKeys struct{}

func (fakeKeys) Lookup(k string) (types.KeyInfo, bool) {
	if k == "sekrit" {
		return types.KeyInfo{Name: "transcriber", Priority: 30, MaxWaitSeconds: 60}, true
	}
	return types.KeyInfo{}, false
}
func (fakeKeys) AnonymousPriority() types.Priority                  { return 0 }
func (fakeKeys) Mint(string, types.Priority) (types.KeyInfo, error) { return types.KeyInfo{}, nil }
func (fakeKeys) List() []types.KeyInfo                              { return nil }
func (fakeKeys) Revoke(string) error                                { return nil }

// fakeBinary stands in for the server's executable: a shell script that
// records how "turnstile setup" was invoked.
const fakeBinary = "#!/bin/sh\necho \"$@\" > \"$HOME/setup-args\"\n"

func newTestServer(t *testing.T) *httptest.Server {
	t.Helper()
	exe := filepath.Join(t.TempDir(), "turnstile")
	if err := os.WriteFile(exe, []byte(fakeBinary), 0o755); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(newHandler(fakeKeys{}, "abc1234", exe, nil))
	t.Cleanup(srv.Close)
	return srv
}

func get(t *testing.T, url, key string) (*http.Response, string) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, url, nil)
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp, string(b)
}

// The generated script must download the served binary, verify it, install
// it and hand over to "turnstile setup" with the server it was fetched from.
func TestInstallScriptEndToEnd(t *testing.T) {
	for _, tool := range []string{"sh", "curl"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skip(tool + " not available")
		}
	}
	srv := newTestServer(t)
	_, script := get(t, srv.URL+"/install.sh", "")

	home := t.TempDir()
	cmd := exec.Command("sh", "-s", "--", "--key", "k1")
	cmd.Stdin = strings.NewReader(script)
	cmd.Env = []string{"HOME=" + home, "PATH=" + os.Getenv("PATH")}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true} // no controlling terminal
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("install.sh: %v\n%s", err, out)
	}
	got, err := os.ReadFile(filepath.Join(home, ".local", "bin", "turnstile"))
	if err != nil || string(got) != fakeBinary {
		t.Fatalf("installed binary = %q, %v", got, err)
	}
	args, _ := os.ReadFile(filepath.Join(home, "setup-args"))
	// Without a terminal the script must not prompt: it passes --yes.
	if want := "setup --server " + srv.URL + " --yes --key k1\n"; string(args) != want {
		t.Fatalf("setup args = %q, want %q", args, want)
	}
	if leftovers, _ := filepath.Glob(filepath.Join(home, ".local", "bin", ".turnstile.*")); len(leftovers) != 0 {
		t.Errorf("temp files left behind: %v", leftovers)
	}
}

func TestInstallScriptRejectsTamperedBinary(t *testing.T) {
	if _, err := exec.LookPath("curl"); err != nil {
		t.Skip("curl not available")
	}
	srv := newTestServer(t)
	_, script := get(t, srv.URL+"/install.sh", "")
	script = strings.Replace(script, "sha='", "sha='0", 1)
	home := t.TempDir()
	cmd := exec.Command("sh", "-s")
	cmd.Stdin = strings.NewReader(script)
	cmd.Env = []string{"HOME=" + home, "PATH=" + os.Getenv("PATH")}
	out, err := cmd.CombinedOutput()
	if err == nil || !strings.Contains(string(out), "checksum mismatch") {
		t.Fatalf("want checksum failure, got %v\n%s", err, out)
	}
	if _, err := os.Stat(filepath.Join(home, ".local", "bin", "turnstile")); err == nil {
		t.Error("tampered binary was installed")
	}
}

func TestBinaryOtherPlatform404(t *testing.T) {
	srv := newTestServer(t)
	resp, body := get(t, srv.URL+"/dl/plan9-mips", "")
	if resp.StatusCode != http.StatusNotFound || !strings.Contains(body, Platform) {
		t.Fatalf("status %d body %q", resp.StatusCode, body)
	}
}

func TestScriptRejectsHostileHost(t *testing.T) {
	srv := newTestServer(t)
	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/install.sh", nil)
	req.Host = "evil';rm -rf ~;'"
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status %d, want 400", resp.StatusCode)
	}
}

func TestWhoami(t *testing.T) {
	srv := newTestServer(t)
	for key, want := range map[string]Whoami{
		"sekrit": {Name: "transcriber", Priority: 30, MaxWaitS: 60},
		"wrong":  {Name: "anonymous", Anonymous: true},
		"":       {Name: "anonymous", Anonymous: true},
	} {
		_, body := get(t, srv.URL+"/whoami", key)
		var got Whoami
		if err := json.Unmarshal([]byte(body), &got); err != nil {
			t.Fatal(err)
		}
		want.ServerVersion, want.SkillVersion = "abc1234", skills.Embedded().Version
		if got != want {
			t.Errorf("key %q: got %+v, want %+v", key, got, want)
		}
	}
}

func TestSkillMatchesEmbedded(t *testing.T) {
	srv := newTestServer(t)
	_, body := get(t, srv.URL+"/skill", "")
	var got skills.Bundle
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatal(err)
	}
	if want := skills.Embedded(); got.Version != want.Version || len(got.Files) != len(want.Files) || got.Files[0].Content != want.Files[0].Content {
		t.Fatalf("GET /skill = version %s (%d files), embedded %s (%d files)", got.Version, len(got.Files), want.Version, len(want.Files))
	}
}
