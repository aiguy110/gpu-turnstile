// Package skills embeds the consumer skill so the turnstile binary can serve
// it (GET /skill) without a separate release. The embedded files are
// text/template sources holding only the contract; Render fills in the facts
// of the server serving them, so nothing site-specific is version-controlled.
package skills

import (
	"bytes"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"fmt"
	"io/fs"
	"sort"
	"strings"
	"text/template"
)

//go:embed turnstile
var embedded embed.FS

// Name is the skill's directory name in every harness.
const Name = "turnstile"

// File is one file of the skill, relative to the skill directory.
type File struct {
	Path    string `json:"path"`
	SHA256  string `json:"sha256"`
	Content string `json:"content"`
}

// Bundle is a complete skill at one version.
type Bundle struct {
	Name    string `json:"name"`
	Version string `json:"version"`
	Files   []File `json:"files"`
}

// Site is what a server tells its consumers about itself. Every field is
// optional; empty ones are left out of the rendered skill.
type Site struct {
	// URL is how consumers reach the server.
	URL string
	// Operator is who issues API keys.
	Operator string
	// Description is appended to the skill's frontmatter description, so
	// agents load the skill for site-specific mentions (host or GPU names).
	Description string
	// GPU describes the GPU(s), e.g. "NVIDIA GeForce RTX 3080, 10240 MiB,
	// driver 580.95.05".
	GPU string
	// Platform is the os-arch of the binary the server distributes.
	Platform string
	// Keys are the named API keys (no secrets), for choosing a priority.
	Keys []SiteKey
	// Scheduler settings, in seconds.
	DefaultMaxWaitS  int
	PreemptionGraceS int
	WarmGraceS       int
	LeaseHeartbeatS  int
	Jobs             *SiteJobs // nil when the job API is disabled
	Notes            string    // operator-written markdown, verbatim
}

// SiteKey is one named key as consumers may see it.
type SiteKey struct {
	Name     string
	Priority int
	MaxWaitS int
}

// SiteJobs is the job API's node settings.
type SiteJobs struct {
	Runtime         string
	Devices         []string
	StopGraceS      int
	VRAMPollS       float64
	VRAMReserveMB   int
	VRAMToleranceMB int
	Caches          []string
}

// Render returns the skill compiled into this binary, filled in for site.
func Render(site Site) (Bundle, error) {
	sub, err := fs.Sub(embedded, Name)
	if err != nil {
		return Bundle{}, err
	}
	// The description sits on one frontmatter line.
	site.Description = strings.Join(strings.Fields(site.Description), " ")
	data := struct {
		Site
		Section string
	}{site, site.section()}
	var files []File
	err = fs.WalkDir(sub, ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		src, err := fs.ReadFile(sub, p)
		if err != nil {
			return err
		}
		t, err := template.New(p).Option("missingkey=error").Parse(string(src))
		if err != nil {
			return err
		}
		var out bytes.Buffer
		if err := t.Execute(&out, data); err != nil {
			return err
		}
		files = append(files, File{Path: p, SHA256: Sum(out.Bytes()), Content: out.String()})
		return nil
	})
	if err != nil {
		return Bundle{}, err
	}
	return NewBundle(files), nil
}

// section is the "This server" markdown: the site's facts, then its notes.
func (s Site) section() string {
	var b strings.Builder
	b.WriteString("## This server\n\nFilled in by the server you installed this skill from. Where the text above\nnames a setting, its value here is the one that applies.\n\n")
	item := func(label, format string, args ...any) {
		fmt.Fprintf(&b, "- **%s:** %s\n", label, fmt.Sprintf(format, args...))
	}
	if s.URL != "" {
		item("URL", "`%s`", s.URL)
	}
	if s.GPU != "" {
		item("GPU", "%s", s.GPU)
	}
	if s.Operator != "" {
		item("Keys issued by", "%s", s.Operator)
	}
	if s.Platform != "" {
		item("Installer platform", "`%s` only", s.Platform)
	}
	item("Default max_wait", "%d s", s.DefaultMaxWaitS)
	item("preemption.graceSeconds", "%d s", s.PreemptionGraceS)
	item("Warm-model grace", "%d s", s.WarmGraceS)
	item("Lease heartbeat timeout", "%d s", s.LeaseHeartbeatS)
	if j := s.Jobs; j != nil {
		item("Job runtime", "`%s`, GPU attached as `%s`", j.Runtime, strings.Join(j.Devices, "`, `"))
		item("Job stop grace (default `grace_s`)", "%d s", j.StopGraceS)
		item("Job VRAM sampling", "every %g s; %d MiB kept in reserve; kill tolerance %d MiB over `vram_mb`",
			j.VRAMPollS, j.VRAMReserveMB, j.VRAMToleranceMB)
		if len(j.Caches) > 0 {
			item("Shared caches", "`%s`", strings.Join(j.Caches, "`, `"))
		}
	} else {
		item("Job API", "disabled on this server")
	}
	if len(s.Keys) > 0 {
		b.WriteString("\nNamed keys (pick a priority relative to these when asking for one):\n\n| Name | Priority | maxWait (s) |\n|---|---|---|\n")
		for _, k := range s.Keys {
			fmt.Fprintf(&b, "| %s | %d | %d |\n", k.Name, k.Priority, k.MaxWaitS)
		}
	}
	if n := strings.TrimSpace(s.Notes); n != "" {
		b.WriteString("\n### Notes from the operator\n\n")
		b.WriteString(n)
		b.WriteString("\n")
	}
	return b.String()
}

// NewBundle sorts files by path and derives the version from their contents,
// so two bundles with the same files always carry the same version.
func NewBundle(files []File) Bundle {
	sort.Slice(files, func(i, j int) bool { return files[i].Path < files[j].Path })
	h := sha256.New()
	for _, f := range files {
		h.Write([]byte(f.Path))
		h.Write([]byte{0})
		h.Write([]byte(f.SHA256))
		h.Write([]byte{0})
	}
	return Bundle{Name: Name, Version: hex.EncodeToString(h.Sum(nil))[:12], Files: files}
}

// Sum is the hex sha256 of b.
func Sum(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}
