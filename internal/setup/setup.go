// Package setup is the client side of the installer: "turnstile setup" and
// "turnstile skill update". Each step is idempotent and reports what it did,
// so running setup again is always safe.
package setup

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/install"
	"github.com/aiguy110/gpu-turnstile/skills"

	"gopkg.in/yaml.v3"
)

// Step statuses.
const (
	Installed = "installed" // created
	Updated   = "updated"   // replaced an older or different copy
	Unchanged = "unchanged" // already current
	OK        = "ok"        // a check passed
	Skipped   = "skipped"   // nothing to do here
	Warning   = "warning"   // done, but something needs the user's attention
	Failed    = "failed"
)

// Step is one reported unit of work.
type Step struct {
	Step   string `json:"step"`
	Target string `json:"target,omitempty"`
	Status string `json:"status"`
	Detail string `json:"detail,omitempty"`
}

// Env is where setup reads and writes. FromEnv fills it from the process.
type Env struct {
	Home       string
	ConfigHome string // $XDG_CONFIG_HOME or ~/.config
	DataHome   string // $XDG_DATA_HOME or ~/.local/share
	Exe        string // the running binary, for the PATH check
	PathEnv    string
	LookPath   func(string) (string, error)
	HTTP       *http.Client
	Now        func() time.Time
}

// FromEnv resolves Env for the current user.
func FromEnv() (Env, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return Env{}, err
	}
	e := Env{
		Home:       home,
		ConfigHome: os.Getenv("XDG_CONFIG_HOME"),
		DataHome:   os.Getenv("XDG_DATA_HOME"),
		PathEnv:    os.Getenv("PATH"),
		LookPath:   exec.LookPath,
		HTTP:       &http.Client{Timeout: 15 * time.Second},
		Now:        time.Now,
	}
	if e.ConfigHome == "" {
		e.ConfigHome = filepath.Join(home, ".config")
	}
	if e.DataHome == "" {
		e.DataHome = filepath.Join(home, ".local", "share")
	}
	if exe, err := os.Executable(); err == nil {
		e.Exe = exe
	}
	return e, nil
}

// ConfigPath is the client config file.
func (e Env) ConfigPath() string { return filepath.Join(e.ConfigHome, "turnstile", "client.yaml") }

// ClientConfig is ~/.config/turnstile/client.yaml.
type ClientConfig struct {
	Server string `yaml:"server"`
	Key    string `yaml:"key,omitempty"`
}

// LoadConfig reads the client config; a missing file is an empty config.
func (e Env) LoadConfig() (ClientConfig, error) {
	var c ClientConfig
	b, err := os.ReadFile(e.ConfigPath())
	if errors.Is(err, fs.ErrNotExist) {
		return c, nil
	}
	if err != nil {
		return c, err
	}
	return c, yaml.Unmarshal(b, &c)
}

// Options are the user's inputs to Setup.
type Options struct {
	Server string // overrides the config file's server
	Key    string // overrides the config file's key
	// Prompt asks for the API key when none is known; nil never prompts.
	Prompt func(label string) (string, error)
}

// Setup runs every step: PATH check, the server's skill into each detected
// harness, client config with a key check, shell completion. The skill comes
// from the server rather than this binary because the server fills in its
// own facts (skills.Render).
func Setup(e Env, o Options) []Step {
	steps := []Step{e.checkPath()}
	steps = append(steps, UpdateSkill(e, o.Server)...)
	steps = append(steps, e.writeConfig(o)...)
	return append(steps, e.installCompletion()...)
}

func (e Env) checkPath() Step {
	s := Step{Step: "path", Target: e.Exe}
	if e.Exe == "" {
		s.Status, s.Detail = Skipped, "cannot locate the running binary"
		return s
	}
	dir := filepath.Dir(e.Exe)
	for _, p := range filepath.SplitList(e.PathEnv) {
		if filepath.Clean(p) == dir {
			s.Status = OK
			return s
		}
	}
	s.Status, s.Detail = Warning, dir+" is not on PATH; add it to your shell profile"
	return s
}

// Harness is an agent harness whose skills directory setup installs into.
type Harness struct {
	Name   string
	Detect []string // any of these existing means the harness is installed
	Dir    string   // its user skills directory
}

// Harnesses lists the supported harnesses for home. pi and omp both read
// ~/.agents/skills, so one copy there serves both.
func Harnesses(home string) []Harness {
	j := func(p ...string) string { return filepath.Join(append([]string{home}, p...)...) }
	return []Harness{
		{Name: "claude-code", Detect: []string{j(".claude")}, Dir: j(".claude", "skills")},
		{Name: "codex", Detect: []string{j(".codex")}, Dir: j(".codex", "skills")},
		{Name: "opencode", Detect: []string{j(".config", "opencode")}, Dir: j(".config", "opencode", "skills")},
		{Name: "pi+omp", Detect: []string{j(".agents"), j(".pi"), j(".omp")}, Dir: j(".agents", "skills")},
	}
}

// InstallSkillEverywhere installs b into every detected harness.
func InstallSkillEverywhere(e Env, b skills.Bundle, server string) []Step {
	var steps []Step
	for _, h := range Harnesses(e.Home) {
		if !anyExists(h.Detect) {
			continue
		}
		steps = append(steps, e.InstallSkill(h, b, server))
	}
	if steps == nil {
		var looked []string
		for _, h := range Harnesses(e.Home) {
			looked = append(looked, h.Name)
		}
		steps = append(steps, Step{Step: "skill", Status: Skipped,
			Detail: "no supported agent harness found (" + strings.Join(looked, ", ") + ")"})
	}
	return steps
}

func anyExists(paths []string) bool {
	for _, p := range paths {
		if _, err := os.Stat(p); err == nil {
			return true
		}
	}
	return false
}

// manifestName sits inside the installed skill directory and records what
// setup wrote, so a later run can tell local edits from an old version.
const manifestName = ".turnstile-skill.json"

// Manifest is the installed skill's record.
type Manifest struct {
	Version     string            `json:"version"`
	Server      string            `json:"server,omitempty"`
	InstalledAt time.Time         `json:"installed_at"`
	Files       map[string]string `json:"files"` // path → sha256
}

// InstallSkill installs b as <h.Dir>/turnstile. A symlinked skill (a dev
// checkout) is left alone; a copy with local edits is moved to a backup
// outside every skills directory before it is replaced.
func (e Env) InstallSkill(h Harness, b skills.Bundle, server string) Step {
	dest := filepath.Join(h.Dir, b.Name)
	s := Step{Step: "skill", Target: dest}
	fail := func(err error) Step { s.Status, s.Detail = Failed, err.Error(); return s }

	st, err := os.Lstat(dest)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		s.Status, s.Detail = Installed, "version "+b.Version
	case err != nil:
		return fail(err)
	case st.Mode()&fs.ModeSymlink != 0:
		target, _ := os.Readlink(dest)
		s.Status, s.Detail = Skipped, "symlink to "+target+" (dev checkout), left alone"
		return s
	case !st.IsDir():
		return fail(fmt.Errorf("%s exists and is not a directory", dest))
	default:
		onDisk, err := readTree(dest)
		if err != nil {
			return fail(err)
		}
		old, _ := readManifest(dest)
		switch {
		case sameFiles(onDisk, b) && old != nil && old.Version == b.Version:
			s.Status, s.Detail = Unchanged, "version "+b.Version
			return s
		case sameFiles(onDisk, b) || (old != nil && sameAsManifest(onDisk, old)):
			s.Status = Updated
			if old != nil && old.Version != b.Version {
				s.Detail = "version " + old.Version + " → " + b.Version
			} else {
				s.Detail = "version " + b.Version
			}
		default:
			backup, err := e.backupPath(h.Name)
			if err != nil {
				return fail(err)
			}
			if err := os.Rename(dest, backup); err != nil {
				return fail(fmt.Errorf("back up locally modified skill: %w", err))
			}
			s.Status, s.Detail = Updated, "version "+b.Version+"; local edits backed up to "+backup
		}
	}
	if err := e.writeSkill(dest, b, server); err != nil {
		return fail(err)
	}
	return s
}

// backupPath returns an unused backup directory for harness, creating its
// parent: <data>/turnstile/skill-backups/<harness>-<time>[-N].
func (e Env) backupPath(harness string) (string, error) {
	root := filepath.Join(e.DataHome, "turnstile", "skill-backups")
	if err := os.MkdirAll(root, 0o755); err != nil {
		return "", err
	}
	base := filepath.Join(root, harness+"-"+e.Now().Format("20060102-150405"))
	p := base
	for n := 2; ; n++ {
		if _, err := os.Lstat(p); errors.Is(err, fs.ErrNotExist) {
			return p, nil
		} else if err != nil {
			return "", err
		}
		p = fmt.Sprintf("%s-%d", base, n)
	}
}

// writeSkill writes b into a temp dir beside dest and swaps it in.
func (e Env) writeSkill(dest string, b skills.Bundle, server string) error {
	parent := filepath.Dir(dest)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return err
	}
	tmp, err := os.MkdirTemp(parent, "."+b.Name+".new-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	m := Manifest{Version: b.Version, Server: server, InstalledAt: e.Now().UTC(), Files: map[string]string{}}
	for _, f := range b.Files {
		p := filepath.Join(tmp, filepath.FromSlash(f.Path))
		if !filepath.IsLocal(f.Path) {
			return fmt.Errorf("skill file %q escapes the skill directory", f.Path)
		}
		if skills.Sum([]byte(f.Content)) != f.SHA256 {
			return fmt.Errorf("skill file %q does not match its sha256", f.Path)
		}
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(p, []byte(f.Content), 0o644); err != nil {
			return err
		}
		m.Files[f.Path] = f.SHA256
	}
	mj, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(tmp, manifestName), append(mj, '\n'), 0o644); err != nil {
		return err
	}
	if err := os.Chmod(tmp, 0o755); err != nil {
		return err
	}
	old := tmp + ".old"
	if err := os.Rename(dest, old); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if err := os.Rename(tmp, dest); err != nil {
		os.Rename(old, dest)
		return err
	}
	return os.RemoveAll(old)
}

// readTree hashes every file under dir except the manifest.
func readTree(dir string) (map[string]string, error) {
	out := map[string]string{}
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, _ := filepath.Rel(dir, p)
		rel = filepath.ToSlash(rel)
		if rel == manifestName {
			return nil
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		out[rel] = skills.Sum(b)
		return nil
	})
	return out, err
}

func readManifest(dir string) (*Manifest, error) {
	b, err := os.ReadFile(filepath.Join(dir, manifestName))
	if err != nil {
		return nil, err
	}
	var m Manifest
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, err
	}
	return &m, nil
}

func sameFiles(onDisk map[string]string, b skills.Bundle) bool {
	if len(onDisk) != len(b.Files) {
		return false
	}
	for _, f := range b.Files {
		if onDisk[f.Path] != f.SHA256 {
			return false
		}
	}
	return true
}

func sameAsManifest(onDisk map[string]string, m *Manifest) bool {
	if len(onDisk) != len(m.Files) {
		return false
	}
	for p, sum := range m.Files {
		if onDisk[p] != sum {
			return false
		}
	}
	return true
}

// writeConfig writes the client config and checks the key against the server.
func (e Env) writeConfig(o Options) []Step {
	path := e.ConfigPath()
	s := Step{Step: "config", Target: path}
	old, err := e.LoadConfig()
	if err != nil {
		s.Status, s.Detail = Failed, err.Error()
		return []Step{s}
	}
	c := old
	if o.Server != "" {
		c.Server = strings.TrimRight(o.Server, "/")
	}
	if o.Key != "" {
		c.Key = o.Key
	}
	if c.Server == "" {
		s.Status, s.Detail = Failed, "no server known; pass --server http://<host>:8080"
		return []Step{s}
	}
	if c.Key == "" && o.Prompt != nil {
		key, err := o.Prompt("API key for " + c.Server + " (from the turnstile operator; blank to skip): ")
		if err != nil {
			s.Status, s.Detail = Failed, "read key: "+err.Error()
			return []Step{s}
		}
		c.Key = strings.TrimSpace(key)
	}
	switch {
	case c == old:
		s.Status = Unchanged
	case old == ClientConfig{}:
		s.Status = Installed
	default:
		s.Status = Updated
	}
	if s.Status != Unchanged {
		if err := writeFileAtomic(path, mustYAML(c), 0o600); err != nil {
			s.Status, s.Detail = Failed, err.Error()
			return []Step{s}
		}
	}
	s.Detail = "server " + c.Server
	return []Step{s, e.checkKey(c)}
}

func (e Env) checkKey(c ClientConfig) Step {
	s := Step{Step: "key", Target: c.Server}
	who, err := Whoami(e.HTTP, c.Server, c.Key)
	switch {
	case err != nil:
		s.Status, s.Detail = Warning, "could not check the key: "+err.Error()
	case c.Key == "":
		s.Status, s.Detail = Skipped, fmt.Sprintf("no key: requests run anonymous at priority %d", who.Priority)
	case who.Anonymous:
		s.Status, s.Detail = Warning, fmt.Sprintf("the server doesn't know this key; requests would run anonymous at priority %d", who.Priority)
	default:
		s.Status, s.Detail = OK, fmt.Sprintf("%s (priority %d)", who.Name, who.Priority)
	}
	return s
}

// Whoami asks the server which identity key resolves to.
func Whoami(c *http.Client, server, key string) (install.Whoami, error) {
	var who install.Whoami
	req, err := http.NewRequest(http.MethodGet, server+"/whoami", nil)
	if err != nil {
		return who, err
	}
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	resp, err := c.Do(req)
	if err != nil {
		return who, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return who, fmt.Errorf("GET /whoami: %s", resp.Status)
	}
	return who, json.NewDecoder(resp.Body).Decode(&who)
}

// FetchSkill downloads the server's current skill bundle.
func FetchSkill(c *http.Client, server string) (skills.Bundle, error) {
	var b skills.Bundle
	resp, err := c.Get(server + "/skill")
	if err != nil {
		return b, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return b, fmt.Errorf("GET /skill: %s", resp.Status)
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 16<<20)).Decode(&b); err != nil {
		return b, err
	}
	if b.Name != skills.Name || len(b.Files) == 0 {
		return b, fmt.Errorf("GET /skill: unexpected bundle %q with %d files", b.Name, len(b.Files))
	}
	if got := skills.NewBundle(b.Files).Version; got != b.Version {
		return b, fmt.Errorf("GET /skill: version %s does not match its files (%s)", b.Version, got)
	}
	return b, nil
}

// UpdateSkill refreshes the skill in every detected harness from server,
// including harnesses installed since the last run.
func UpdateSkill(e Env, server string) []Step {
	if server == "" {
		c, err := e.LoadConfig()
		if err != nil {
			return []Step{{Step: "skill", Status: Failed, Detail: err.Error()}}
		}
		server = c.Server
	}
	if server == "" {
		return []Step{{Step: "skill", Status: Failed, Detail: "no server known; pass --server or run turnstile setup"}}
	}
	server = strings.TrimRight(server, "/")
	b, err := FetchSkill(e.HTTP, server)
	if err != nil {
		return []Step{{Step: "skill", Target: server, Status: Failed, Detail: err.Error()}}
	}
	return InstallSkillEverywhere(e, b, server)
}

func mustYAML(v any) []byte {
	b, err := yaml.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}

func writeFileAtomic(path string, data []byte, mode os.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Chmod(mode); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}
