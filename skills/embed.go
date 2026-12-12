// Package skills embeds the consumer skill so the turnstile binary can install
// it (turnstile setup) and serve it (GET /skill) without a separate release.
package skills

import (
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"io/fs"
	"sort"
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

// Embedded returns the skill compiled into this binary.
func Embedded() Bundle {
	sub, err := fs.Sub(embedded, Name)
	if err != nil {
		panic(err)
	}
	var files []File
	err = fs.WalkDir(sub, ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		b, err := fs.ReadFile(sub, p)
		if err != nil {
			return err
		}
		files = append(files, File{Path: p, SHA256: Sum(b), Content: string(b)})
		return nil
	})
	if err != nil {
		panic(err)
	}
	return NewBundle(files)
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
