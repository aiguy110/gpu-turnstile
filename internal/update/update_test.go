package update

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

// binary is a stand-in release build: it answers -version like turnstile.
func binary(version string) string { return "#!/bin/sh\necho turnstile " + version + "\n" }

// release serves VERSION, SHA256SUMS and one linux-amd64 asset; sum overrides
// the asset's listed checksum when non-empty.
type release struct {
	srv       *httptest.Server
	assetHits atomic.Int32
}

func newRelease(t *testing.T, version, sum string) *release {
	return newSkewedRelease(t, version, version, sum)
}

// newSkewedRelease serves VERSION=version with an asset that reports binVersion.
func newSkewedRelease(t *testing.T, version, binVersion, sum string) *release {
	t.Helper()
	body := binary(binVersion)
	if sum == "" {
		h := sha256.Sum256([]byte(body))
		sum = hex.EncodeToString(h[:])
	}
	r := &release{}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /latest/VERSION", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintln(w, version)
	})
	mux.HandleFunc("GET /latest/SHA256SUMS", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintf(w, "%s  turnstile-linux-amd64\n%s  turnstile-darwin-arm64\n", sum, strings.Repeat("0", 64))
	})
	mux.HandleFunc("GET /latest/turnstile-linux-amd64", func(w http.ResponseWriter, _ *http.Request) {
		r.assetHits.Add(1)
		fmt.Fprint(w, body)
	})
	r.srv = httptest.NewServer(mux)
	t.Cleanup(r.srv.Close)
	return r
}

// fakeSystemctl records commands; is-active succeeds for units in active.
type fakeRunner struct {
	active map[string]bool
	fail   map[string]bool // command lines that fail
	calls  []string
}

func (f *fakeRunner) run(name string, args ...string) error {
	line := strings.Join(append([]string{name}, args...), " ")
	f.calls = append(f.calls, line)
	if len(args) == 4 && args[1] == "is-active" && !f.active[args[3]] {
		return errors.New("inactive")
	}
	if f.fail[line] {
		return errors.New("exit status 1")
	}
	return nil
}

func (f *fakeRunner) called(prefix string) bool {
	for _, c := range f.calls {
		if strings.HasPrefix(c, prefix) {
			return true
		}
	}
	return false
}

// fakeExe writes an "installed" binary into a fresh directory.
func fakeExe(t *testing.T) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "turnstile")
	if err := os.WriteFile(p, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func opts(r *release, exe, current string, run *fakeRunner, out *bytes.Buffer) Options {
	return Options{
		BaseURL: r.srv.URL + "/latest",
		Current: current,
		Exe:     exe,
		GOOS:    "linux",
		GOARCH:  "amd64",
		HTTP:    r.srv.Client(),
		Run:     run.run,
		Out:     out,
	}
}

func assertUntouched(t *testing.T, exe string) {
	t.Helper()
	b, err := os.ReadFile(exe)
	if err != nil || string(b) != "old" {
		t.Errorf("exe = %q, %v; want untouched", b, err)
	}
	entries, _ := os.ReadDir(filepath.Dir(exe))
	if len(entries) != 1 {
		var names []string
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Errorf("dir holds %v; want only the binary", names)
	}
}

func TestUpToDateIsNoOp(t *testing.T) {
	r := newRelease(t, "abc1234", "")
	exe := fakeExe(t)
	run := &fakeRunner{active: map[string]bool{nodeUnit: true}}
	var out bytes.Buffer
	if err := Run(opts(r, exe, "abc1234", run, &out)); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "turnstile abc1234 is up to date") {
		t.Errorf("out = %q", out.String())
	}
	if r.assetHits.Load() != 0 || len(run.calls) != 0 {
		t.Errorf("asset hits %d, calls %v; want none", r.assetHits.Load(), run.calls)
	}
	assertUntouched(t, exe)
}

func TestUpdateReplacesBinary(t *testing.T) {
	for _, tc := range []struct {
		name, current string
		force         bool
	}{
		{"newer release", "abc1234", false},
		{"dev build", "dev", false},
		{"forced reinstall", "def5678", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRelease(t, "def5678", "")
			exe := fakeExe(t)
			var out bytes.Buffer
			o := opts(r, exe, tc.current, &fakeRunner{}, &out)
			o.Force = tc.force
			if err := Run(o); err != nil {
				t.Fatal(err)
			}
			b, _ := os.ReadFile(exe)
			if string(b) != binary("def5678") {
				t.Errorf("exe = %q", b)
			}
			st, _ := os.Stat(exe)
			if st.Mode().Perm() != 0o755 {
				t.Errorf("mode = %v", st.Mode())
			}
			want := fmt.Sprintf("updated turnstile %s -> def5678 (%s)", tc.current, exe)
			if !strings.Contains(out.String(), want) {
				t.Errorf("out = %q, want %q", out.String(), want)
			}
			if entries, _ := os.ReadDir(filepath.Dir(exe)); len(entries) != 1 {
				t.Errorf("%d entries left in dir", len(entries))
			}
		})
	}
}

func TestChecksumMismatchLeavesBinary(t *testing.T) {
	r := newRelease(t, "def5678", strings.Repeat("ab", 32))
	exe := fakeExe(t)
	err := Run(opts(r, exe, "abc1234", &fakeRunner{}, &bytes.Buffer{}))
	if err == nil || !strings.Contains(err.Error(), "checksum mismatch") || !strings.Contains(err.Error(), strings.Repeat("ab", 32)) {
		t.Fatalf("err = %v", err)
	}
	assertUntouched(t, exe)
}

func TestStaleBinaryRejected(t *testing.T) {
	for _, force := range []bool{false, true} {
		r := newSkewedRelease(t, "def5678", "abc1234", "")
		exe := fakeExe(t)
		o := opts(r, exe, "abc1234", &fakeRunner{}, &bytes.Buffer{})
		o.Force = force
		err := Run(o)
		want := "release still propagating: VERSION says def5678 but the downloaded binary is abc1234; try again in a few minutes"
		if err == nil || err.Error() != want {
			t.Fatalf("force=%v: err = %v", force, err)
		}
		assertUntouched(t, exe)
	}
}

func TestPlatformMissing(t *testing.T) {
	r := newRelease(t, "def5678", "")
	exe := fakeExe(t)
	o := opts(r, exe, "abc1234", &fakeRunner{}, &bytes.Buffer{})
	o.GOARCH = "riscv64"
	err := Run(o)
	if err == nil || err.Error() != "no release build for linux-riscv64" {
		t.Fatalf("err = %v", err)
	}
	assertUntouched(t, exe)
}

func TestMissingFileNamesURL(t *testing.T) {
	r := newRelease(t, "def5678", "")
	o := opts(r, fakeExe(t), "abc1234", &fakeRunner{}, &bytes.Buffer{})
	o.BaseURL = r.srv.URL + "/nope/"
	err := Run(o)
	if err == nil || !strings.Contains(err.Error(), r.srv.URL+"/nope/VERSION") || !strings.Contains(err.Error(), "404") {
		t.Fatalf("err = %v", err)
	}
}

func TestCheckChangesNothing(t *testing.T) {
	r := newRelease(t, "def5678", "")
	exe := fakeExe(t)
	run := &fakeRunner{active: map[string]bool{nodeUnit: true, controllerUnit: true}}
	var out bytes.Buffer
	o := opts(r, exe, "abc1234", run, &out)
	o.Check, o.Systemd = true, true
	if err := Run(o); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "abc1234 -> def5678 available") {
		t.Errorf("out = %q", out.String())
	}
	if r.assetHits.Load() != 0 || len(run.calls) != 0 {
		t.Errorf("asset hits %d, calls %v; want none", r.assetHits.Load(), run.calls)
	}
	assertUntouched(t, exe)
}

func TestUnits(t *testing.T) {
	for _, tc := range []struct {
		name               string
		active             map[string]bool
		restartNode, noted bool
	}{
		{"none active", nil, false, false},
		{"node active", map[string]bool{nodeUnit: true}, true, false},
		{"controller active", map[string]bool{controllerUnit: true}, false, true},
		{"both active", map[string]bool{nodeUnit: true, controllerUnit: true}, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRelease(t, "def5678", "")
			run := &fakeRunner{active: tc.active}
			var out bytes.Buffer
			o := opts(r, fakeExe(t), "abc1234", run, &out)
			o.Systemd = true
			if err := Run(o); err != nil {
				t.Fatal(err)
			}
			if got := run.called("systemctl --user restart " + nodeUnit); got != tc.restartNode {
				t.Errorf("node restarted = %v, calls %v", got, run.calls)
			}
			if got := strings.Contains(out.String(), "restarted "+nodeUnit); got != tc.restartNode {
				t.Errorf("out = %q", out.String())
			}
			if run.called("systemctl --user restart " + controllerUnit) {
				t.Errorf("controller restarted: %v", run.calls)
			}
			note := controllerUnit + " keeps running its old binary until restarted; restart it when the queue is idle (systemctl --user restart turnstile)"
			if got := strings.Contains(out.String(), note); got != tc.noted {
				t.Errorf("out = %q, want note %v", out.String(), tc.noted)
			}
		})
	}
}

func TestNodeRestartFailureIsError(t *testing.T) {
	r := newRelease(t, "def5678", "")
	run := &fakeRunner{
		active: map[string]bool{nodeUnit: true},
		fail:   map[string]bool{"systemctl --user restart " + nodeUnit: true},
	}
	o := opts(r, fakeExe(t), "abc1234", run, &bytes.Buffer{})
	o.Systemd = true
	if err := Run(o); err == nil || !strings.Contains(err.Error(), "restart "+nodeUnit) {
		t.Fatalf("err = %v", err)
	}
}

func TestSkillUpdate(t *testing.T) {
	for _, tc := range []struct {
		name          string
		config, fails bool
	}{
		{"no client config", false, false},
		{"client config", true, false},
		{"skill update fails", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRelease(t, "def5678", "")
			exe := fakeExe(t)
			cfg := filepath.Join(t.TempDir(), "client.yaml")
			if tc.config {
				os.WriteFile(cfg, []byte("server: http://x\n"), 0o600)
			}
			run := &fakeRunner{fail: map[string]bool{exe + " skill update": tc.fails}}
			var out bytes.Buffer
			o := opts(r, exe, "abc1234", run, &out)
			o.ClientConfig = cfg
			if err := Run(o); err != nil {
				t.Fatal(err)
			}
			if got := run.called(exe + " skill update"); got != tc.config {
				t.Errorf("skill update ran = %v, calls %v", got, run.calls)
			}
			if got := strings.Contains(out.String(), "warning: skill update failed"); got != tc.fails {
				t.Errorf("out = %q", out.String())
			}
		})
	}
}
