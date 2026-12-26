// Package blobs is turnstile's content-addressed file store (ROADMAP.md §6.3).
// The controller keeps the job inputs consumers upload in one, and each node
// keeps the inputs it fetched from the controller in another.
package blobs

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const (
	// Retention is how long a blob is kept after its last use.
	Retention = 14 * 24 * time.Hour
	// SweepInterval is how often owners of a store should call Sweep.
	SweepInterval = time.Hour
	// Prefix starts every digest; 64 lower-case hex digits follow.
	Prefix = "sha256:"
)

// ErrDigestMismatch: the content is not what its digest says.
var ErrDigestMismatch = errors.New("content does not match its digest")

// ValidDigest reports whether d is a digest as this package writes them.
func ValidDigest(d string) bool {
	h, ok := strings.CutPrefix(d, Prefix)
	return ok && len(h) == 2*sha256.Size && strings.Trim(h, "0123456789abcdef") == ""
}

// Store holds blobs as read-only files, <dir>/sha256/<hex digest>. A file
// appears there only once it is complete and verified. Its modification time is
// when it was last used.
type Store struct {
	files, tmp string
	mu         sync.Mutex // makes finding a blob and marking it used one step
}

// Open opens the store at dir, creating it if needed, and deletes what
// unfinished writes left behind. No other process may use dir.
func Open(dir string) (*Store, error) {
	s := &Store{files: filepath.Join(dir, "sha256"), tmp: filepath.Join(dir, "tmp")}
	if err := os.RemoveAll(s.tmp); err != nil {
		return nil, err
	}
	for _, d := range []string{dir, s.files, s.tmp} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			return nil, err
		}
	}
	return s, nil
}

// Path is the file of the blob with the valid digest d, if it is stored.
func (s *Store) Path(d string) string {
	return filepath.Join(s.files, strings.TrimPrefix(d, Prefix))
}

// Size returns the blob's size in bytes; ok is false when it is not stored.
func (s *Store) Size(d string) (size int64, ok bool) {
	info, err := os.Stat(s.Path(d))
	if err != nil {
		return 0, false
	}
	return info.Size(), true
}

// Use reports whether the blob is stored and, if so, keeps it for another
// Retention.
func (s *Store) Use(d string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	err := os.Chtimes(s.Path(d), time.Time{}, time.Now())
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

// Sweep deletes the blobs last used before cutoff, except those keep wants.
func (s *Store) Sweep(cutoff time.Time, keep func(digest string) bool) (removed int, err error) {
	entries, err := os.ReadDir(s.files)
	if err != nil {
		return 0, err
	}
	for _, e := range entries {
		if keep(Prefix + e.Name()) {
			continue
		}
		s.mu.Lock()
		info, serr := e.Info() // reads the time now, not when listed
		if serr == nil && info.ModTime().Before(cutoff) {
			if serr = os.Remove(filepath.Join(s.files, e.Name())); serr == nil {
				removed++
			}
		}
		s.mu.Unlock()
		err = errors.Join(err, serr)
	}
	return removed, err
}

// Writer receives one blob. Close discards it unless Commit succeeded.
type Writer struct {
	s    *Store
	f    *os.File
	hash hash.Hash
	size int64
}

// Create starts a new blob.
func (s *Store) Create() (*Writer, error) {
	f, err := os.CreateTemp(s.tmp, "")
	if err != nil {
		return nil, err
	}
	return &Writer{s: s, f: f, hash: sha256.New()}, nil
}

func (w *Writer) Write(p []byte) (int, error) {
	n, err := w.f.Write(p)
	w.hash.Write(p[:n])
	w.size += int64(n)
	return n, err
}

// Size is the number of bytes written so far.
func (w *Writer) Size() int64 { return w.size }

// Commit stores what was written and returns its digest. It fails with
// ErrDigestMismatch when want is set and is another digest.
func (w *Writer) Commit(want string) (digest string, err error) {
	digest = Prefix + hex.EncodeToString(w.hash.Sum(nil))
	if want != "" && digest != want {
		return "", fmt.Errorf("%w: want %s, got %s (%d bytes)", ErrDigestMismatch, want, digest, w.size)
	}
	if err := w.f.Chmod(0o444); err != nil {
		return "", err
	}
	if err := w.f.Sync(); err != nil {
		return "", err
	}
	w.s.mu.Lock()
	defer w.s.mu.Unlock()
	return digest, os.Rename(w.f.Name(), w.s.Path(digest))
}

// Close ends the write.
func (w *Writer) Close() error {
	err := w.f.Close()
	if rerr := os.Remove(w.f.Name()); err == nil && !errors.Is(rerr, fs.ErrNotExist) {
		err = rerr
	}
	return err
}
