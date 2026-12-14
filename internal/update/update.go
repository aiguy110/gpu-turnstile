// Package update is "turnstile update": replace the running binary with the
// latest release build for this platform, verified against the release's
// SHA256SUMS, then restart the node unit and refresh the consumer skill.
package update

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

// DefaultBaseURL is the rolling "latest" GitHub release CI publishes on every
// push to main.
const DefaultBaseURL = "https://github.com/aiguy110/gpu-turnstile/releases/download/latest/"

// BaseURLEnv overrides DefaultBaseURL (mirrors, tests).
const BaseURLEnv = "TURNSTILE_RELEASE_URL"

// Unit names managed after an update.
const (
	nodeUnit       = "turnstile-node.service"
	controllerUnit = "turnstile.service"
)

// Runner runs a command to completion; a non-zero exit is an error.
type Runner func(name string, args ...string) error

// Options are the inputs to Run.
type Options struct {
	BaseURL string // release download base; "" is DefaultBaseURL
	Current string // the running build's version; "dev" never matches a release
	Exe     string // the running executable, symlinks resolved (see Executable)
	GOOS    string // "" is runtime.GOOS
	GOARCH  string // "" is runtime.GOARCH
	Check   bool   // report current vs latest and change nothing
	Force   bool   // reinstall even when the release is the running version
	// Systemd enables managing systemd user units after the replace.
	Systemd bool
	// ClientConfig is the client config path; when that file exists the new
	// binary runs "skill update" after the replace.
	ClientConfig string
	HTTP         *http.Client // nil is a client with download timeouts
	Run          Runner       // nil runs commands with output to Out
	Out          io.Writer    // progress lines; nil discards
}

// BaseURL returns $TURNSTILE_RELEASE_URL, or DefaultBaseURL when unset.
func BaseURL() string {
	if u := os.Getenv(BaseURLEnv); u != "" {
		return u
	}
	return DefaultBaseURL
}

// Executable is the running binary with symlinks resolved, so the replace
// lands on the real file rather than turning a symlink into a copy.
func Executable() (string, error) {
	p, err := os.Executable()
	if err != nil {
		return "", err
	}
	return filepath.EvalSymlinks(p)
}

// HaveSystemd reports whether this machine manages units with systemctl.
func HaveSystemd() bool {
	if runtime.GOOS != "linux" {
		return false
	}
	_, err := exec.LookPath("systemctl")
	return err == nil
}

// Run performs the update described by o.
func Run(o Options) error {
	if o.BaseURL == "" {
		o.BaseURL = DefaultBaseURL
	}
	if o.GOOS == "" {
		o.GOOS = runtime.GOOS
	}
	if o.GOARCH == "" {
		o.GOARCH = runtime.GOARCH
	}
	if o.HTTP == nil {
		o.HTTP = defaultClient()
	}
	if o.Out == nil {
		o.Out = io.Discard
	}
	if o.Run == nil {
		o.Run = execRunner(o.Out)
	}
	base := strings.TrimRight(o.BaseURL, "/") + "/"

	latest, err := fetchVersion(o.HTTP, base+"VERSION")
	if err != nil {
		return err
	}
	sums, err := fetchSums(o.HTTP, base+"SHA256SUMS")
	if err != nil {
		return err
	}
	platform := o.GOOS + "-" + o.GOARCH
	asset := "turnstile-" + platform
	want, ok := sums[asset]
	if !ok {
		return fmt.Errorf("no release build for %s", platform)
	}

	upToDate := latest == o.Current && o.Current != "dev"
	if o.Check {
		if upToDate {
			fmt.Fprintf(o.Out, "turnstile %s is up to date\n", o.Current)
		} else {
			fmt.Fprintf(o.Out, "turnstile %s -> %s available (%s); run turnstile update\n", o.Current, latest, o.Exe)
		}
		return nil
	}
	if upToDate && !o.Force {
		fmt.Fprintf(o.Out, "turnstile %s is up to date\n", o.Current)
		return nil
	}

	if err := replace(o.HTTP, base+asset, want, latest, o.Exe); err != nil {
		return err
	}
	fmt.Fprintf(o.Out, "updated turnstile %s -> %s (%s)\n", o.Current, latest, o.Exe)

	var restartErr error
	if o.Systemd {
		restartErr = o.restartUnits()
	}
	if o.ClientConfig != "" {
		if _, err := os.Stat(o.ClientConfig); err == nil {
			if err := o.Run(o.Exe, "skill", "update"); err != nil {
				fmt.Fprintf(o.Out, "warning: skill update failed: %v\n", err)
			}
		}
	}
	return restartErr
}

// restartUnits restarts an active node unit. The controller unit is never
// restarted: that drops leases and in-flight requests, so it waits for the
// operator and an idle queue.
func (o Options) restartUnits() error {
	var err error
	if o.Run("systemctl", "--user", "is-active", "--quiet", nodeUnit) == nil {
		if e := o.Run("systemctl", "--user", "restart", nodeUnit); e != nil {
			err = fmt.Errorf("restart %s: %w", nodeUnit, e)
		} else {
			fmt.Fprintf(o.Out, "restarted %s\n", nodeUnit)
		}
	}
	if o.Run("systemctl", "--user", "is-active", "--quiet", controllerUnit) == nil {
		fmt.Fprintf(o.Out, "%s keeps running its old binary until restarted; restart it when the queue is idle (systemctl --user restart turnstile)\n", controllerUnit)
	}
	return err
}

// replace downloads url into a temp file beside exe, checks its sha256 and
// that it reports version, and renames it over exe. A running process keeps
// its old inode.
func replace(c *http.Client, url, want, version, exe string) (err error) {
	dir := filepath.Dir(exe)
	f, err := os.CreateTemp(dir, "."+filepath.Base(exe)+".update-")
	if err != nil {
		return fmt.Errorf("cannot write next to %s (%v); reinstall turnstile to a directory you can write, such as ~/.local/bin, and update from there", exe, err)
	}
	defer func() {
		if err != nil {
			f.Close()
			os.Remove(f.Name())
		}
	}()
	body, err := get(c, url)
	if err != nil {
		return err
	}
	defer body.Close()
	h := sha256.New()
	if _, err := io.Copy(io.MultiWriter(f, h), body); err != nil {
		return fmt.Errorf("download %s: %w", url, err)
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != want {
		return fmt.Errorf("checksum mismatch for %s: got %s, want %s", url, got, want)
	}
	if err := f.Chmod(0o755); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	// GitHub's edge caches each asset's redirect for minutes after CI
	// replaces the rolling release, so VERSION can be fresh while
	// SHA256SUMS and the binary are a matching older pair.
	got, err := binaryVersion(f.Name())
	if err != nil {
		return err
	}
	if got != version {
		return fmt.Errorf("release still propagating: VERSION says %s but the downloaded binary is %s; try again in a few minutes", version, got)
	}
	return os.Rename(f.Name(), exe)
}

// binaryVersion runs path -version, which prints "turnstile <version>".
func binaryVersion(path string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, path, "-version").Output()
	if err != nil {
		return "", fmt.Errorf("run downloaded binary -version: %w", err)
	}
	v, ok := strings.CutPrefix(strings.TrimSpace(string(out)), "turnstile ")
	if !ok {
		return "", fmt.Errorf("downloaded binary -version printed %q", out)
	}
	return v, nil
}

func fetchVersion(c *http.Client, url string) (string, error) {
	b, err := fetchSmall(c, url)
	if err != nil {
		return "", err
	}
	v := strings.TrimSpace(string(b))
	if v == "" || strings.ContainsAny(v, " \t\n") {
		return "", fmt.Errorf("%s: malformed version %q", url, v)
	}
	return v, nil
}

// fetchSums parses sha256sum output: "<64 hex>  <name>" per line.
func fetchSums(c *http.Client, url string) (map[string]string, error) {
	b, err := fetchSmall(c, url)
	if err != nil {
		return nil, err
	}
	sums := map[string]string{}
	sc := bufio.NewScanner(strings.NewReader(string(b)))
	for sc.Scan() {
		f := strings.Fields(sc.Text())
		if len(f) == 0 {
			continue
		}
		if len(f) != 2 || len(f[0]) != sha256.Size*2 {
			return nil, fmt.Errorf("%s: malformed line %q", url, sc.Text())
		}
		if _, err := hex.DecodeString(f[0]); err != nil {
			return nil, fmt.Errorf("%s: malformed line %q", url, sc.Text())
		}
		sums[strings.TrimPrefix(f[1], "*")] = strings.ToLower(f[0])
	}
	return sums, nil
}

func fetchSmall(c *http.Client, url string) ([]byte, error) {
	body, err := get(c, url)
	if err != nil {
		return nil, err
	}
	defer body.Close()
	b, err := io.ReadAll(io.LimitReader(body, 1<<20))
	if err != nil {
		return nil, fmt.Errorf("download %s: %w", url, err)
	}
	return b, nil
}

func get(c *http.Client, url string) (io.ReadCloser, error) {
	resp, err := c.Get(url)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, fmt.Errorf("GET %s: %s", url, resp.Status)
	}
	return resp.Body, nil
}

// defaultClient bounds a stalled server and the whole binary download.
func defaultClient() *http.Client {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.ResponseHeaderTimeout = 30 * time.Second
	return &http.Client{Transport: t, Timeout: 10 * time.Minute}
}

func execRunner(out io.Writer) Runner {
	return func(name string, args ...string) error {
		cmd := exec.Command(name, args...)
		// An is-active probe's failure is its answer; without a user bus
		// systemctl would print "Failed to connect to bus" per unit.
		if len(args) < 2 || args[1] != "is-active" {
			cmd.Stdout, cmd.Stderr = out, out
		}
		return cmd.Run()
	}
}
