// Package install serves what a consumer machine needs to set itself up:
// the installer script (GET /install.sh), the turnstile binary it downloads
// (GET /dl/{os}-{arch}), the consumer skill (GET /skill) and a key check
// (GET /whoami). All of it comes from the running binary, so there is no
// separate release channel: what the server runs is what consumers install.
package install

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"text/template"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/types"
	"github.com/aiguy110/gpu-turnstile/skills"
)

// Handler serves the install endpoints.
type Handler struct {
	ks      types.KeyStore
	version string
	skill   skills.Bundle
	skillJS []byte
	log     *slog.Logger
	mux     *http.ServeMux

	exePath string // the binary served at /dl/{Platform}
	exeOnce sync.Once
	exe     *os.File
	exeSize int64
	exeSum  string
	exeTime time.Time
	exeErr  error
}

// Platform is the only os-arch /dl serves: the server's own.
var Platform = runtime.GOOS + "-" + runtime.GOARCH

// New builds the handler. version is the server's build version.
func New(ks types.KeyStore, version string, log *slog.Logger) *Handler {
	exe := "/proc/self/exe" // the running inode, even after the file is replaced
	if runtime.GOOS != "linux" {
		exe, _ = os.Executable()
	}
	return newHandler(ks, version, exe, log)
}

func newHandler(ks types.KeyStore, version, exePath string, log *slog.Logger) *Handler {
	if log == nil {
		log = slog.Default()
	}
	h := &Handler{ks: ks, version: version, skill: skills.Embedded(), exePath: exePath, log: log}
	js, err := json.Marshal(struct {
		skills.Bundle
		ServerVersion string `json:"server_version"`
	}{h.skill, version})
	if err != nil {
		panic(err)
	}
	h.skillJS = js
	mux := http.NewServeMux()
	mux.HandleFunc("GET /install.sh", h.handleScript)
	mux.HandleFunc("GET /dl/{platform}", h.handleBinary)
	mux.HandleFunc("GET /skill", h.handleSkill)
	mux.HandleFunc("GET /whoami", h.handleWhoami)
	h.mux = mux
	return h
}

// ServeHTTP implements http.Handler.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) { h.mux.ServeHTTP(w, r) }

// binary opens the served executable and hashes it, once. The file stays
// open: reads go through ReadAt, so concurrent downloads don't share an offset.
func (h *Handler) binary() error {
	h.exeOnce.Do(func() {
		f, err := os.Open(h.exePath)
		if err != nil {
			h.exeErr = err
			return
		}
		st, err := f.Stat()
		if err != nil {
			f.Close()
			h.exeErr = err
			return
		}
		sum := sha256.New()
		if _, err := io.Copy(sum, io.NewSectionReader(f, 0, st.Size())); err != nil {
			f.Close()
			h.exeErr = err
			return
		}
		h.exe, h.exeSize, h.exeTime = f, st.Size(), st.ModTime()
		h.exeSum = hex.EncodeToString(sum.Sum(nil))
	})
	return h.exeErr
}

// hostRE limits the Host header to what can be pasted into the script
// unquoted-safe: names, IPv4, bracketed IPv6, and a port.
var hostRE = regexp.MustCompile(`^(\[[0-9A-Fa-f:.]+\]|[A-Za-z0-9.-]+)(:[0-9]{1,5})?$`)

// serverURL is the URL the client reached us at, which is the one the script
// should keep using.
func serverURL(r *http.Request) (string, bool) {
	if !hostRE.MatchString(r.Host) {
		return "", false
	}
	scheme := "http"
	if r.TLS != nil || strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https") {
		scheme = "https"
	}
	return scheme + "://" + r.Host, true
}

func (h *Handler) handleScript(w http.ResponseWriter, r *http.Request) {
	server, ok := serverURL(r)
	if !ok {
		http.Error(w, "unusable Host header", http.StatusBadRequest)
		return
	}
	if err := h.binary(); err != nil {
		h.log.Error("install: open executable", "path", h.exePath, "err", err)
		http.Error(w, "turnstile cannot read its own binary", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/x-shellscript; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	if err := scriptTmpl.Execute(w, map[string]string{
		"Server": server, "Version": h.version, "Platform": Platform, "SHA256": h.exeSum,
	}); err != nil {
		h.log.Warn("install: write script", "err", err)
	}
}

func (h *Handler) handleBinary(w http.ResponseWriter, r *http.Request) {
	if p := r.PathValue("platform"); p != Platform {
		http.Error(w, fmt.Sprintf("no turnstile binary for %s here; this server has %s", p, Platform), http.StatusNotFound)
		return
	}
	if err := h.binary(); err != nil {
		h.log.Error("install: open executable", "path", h.exePath, "err", err)
		http.Error(w, "turnstile cannot read its own binary", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", `attachment; filename="turnstile"`)
	w.Header().Set("X-Turnstile-Version", h.version)
	w.Header().Set("X-Checksum-Sha256", h.exeSum)
	http.ServeContent(w, r, "", h.exeTime, io.NewSectionReader(h.exe, 0, h.exeSize))
}

func (h *Handler) handleSkill(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.Write(h.skillJS)
}

// Whoami is GET /whoami: the identity a bearer token resolves to.
type Whoami struct {
	Name          string         `json:"name"`
	Anonymous     bool           `json:"anonymous"`
	Priority      types.Priority `json:"priority"`
	MaxWaitS      int            `json:"max_wait_s"`
	MinMaxWaitS   int            `json:"min_max_wait_s"`
	ServerVersion string         `json:"server_version"`
	SkillVersion  string         `json:"skill_version"`
}

func (h *Handler) handleWhoami(w http.ResponseWriter, r *http.Request) {
	out := Whoami{Name: "anonymous", Anonymous: true, Priority: h.ks.AnonymousPriority(),
		ServerVersion: h.version, SkillVersion: h.skill.Version}
	token, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if info, ok := h.ks.Lookup(strings.TrimSpace(token)); ok {
		out.Name, out.Anonymous, out.Priority = info.Name, false, info.Priority
		out.MaxWaitS, out.MinMaxWaitS = info.MaxWaitSeconds, info.MinMaxWaitSeconds
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(out)
}

// scriptTmpl is the POSIX sh installer. Every substituted value is either
// validated (Server) or generated by us (Version, Platform, SHA256).
var scriptTmpl = template.Must(template.New("install.sh").Parse(`#!/bin/sh
# turnstile installer, generated by turnstile {{.Version}} at {{.Server}}.
#   curl -fsSL {{.Server}}/install.sh | sh
#   curl -fsSL {{.Server}}/install.sh | sh -s -- --key <api key>
# Installs the turnstile binary to ${TURNSTILE_BIN_DIR:-~/.local/bin} (no sudo),
# then runs "turnstile setup": the consumer skill for every detected agent
# harness, ~/.config/turnstile/client.yaml, and shell completion.
set -eu

server='{{.Server}}'
version='{{.Version}}'

os=$(uname -s | tr '[:upper:]' '[:lower:]')
case $(uname -m) in
  x86_64|amd64) arch=amd64 ;;
  aarch64|arm64) arch=arm64 ;;
  *) arch=$(uname -m) ;;
esac
case "$os-$arch" in
  {{.Platform}}) sha='{{.SHA256}}' ;;
  *) echo "turnstile: $server has no binary for $os-$arch (it serves {{.Platform}})" >&2; exit 1 ;;
esac

bindir=${TURNSTILE_BIN_DIR:-$HOME/.local/bin}
mkdir -p "$bindir"
tmp=$(mktemp "$bindir/.turnstile.XXXXXX")
trap 'rm -f "$tmp"' EXIT
curl -fsSL "$server/dl/$os-$arch" -o "$tmp"
if command -v sha256sum >/dev/null 2>&1; then
  got=$(sha256sum "$tmp" | cut -d' ' -f1)
else
  got=$(shasum -a 256 "$tmp" | cut -d' ' -f1)
fi
if [ "$got" != "$sha" ]; then
  echo "turnstile: checksum mismatch for $server/dl/$os-$arch (got $got, want $sha)" >&2
  exit 1
fi
chmod 755 "$tmp"
mv -f "$tmp" "$bindir/turnstile"
trap - EXIT
echo "installed turnstile $version to $bindir/turnstile"

if (: </dev/tty) 2>/dev/null; then
  "$bindir/turnstile" setup --server "$server" "$@" </dev/tty
else
  "$bindir/turnstile" setup --server "$server" --yes "$@"
fi
`))
