package jobs

import (
	"io/fs"
	"os"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/node"
)

// Artifacts live on local disk under the job's directory, one subdirectory per
// declared output: bind-mounted into the container, or received from the node
// that ran it. Containers control their contents, so every read goes through
// os.Root (no escaping via symlinks or "..") and only regular files and
// directories are ever served.

// Artifact is one file in a job's artifact tree.
type Artifact struct {
	Path    string    `json:"path"`
	Size    int64     `json:"size"`
	ModTime time.Time `json:"mod_time"`
}

func listArtifacts(root string) ([]Artifact, error) {
	out := []Artifact{}
	err := node.WalkFiles(root, nil, func(_ fs.FS, p string, info fs.FileInfo) error {
		out = append(out, Artifact{Path: p, Size: info.Size(), ModTime: info.ModTime().UTC()})
		return nil
	})
	return out, err
}

// openArtifact opens one regular file under root.
func openArtifact(root, rel string) (*os.File, fs.FileInfo, error) {
	r, err := os.OpenRoot(root)
	if err != nil {
		return nil, nil, err
	}
	defer r.Close()
	info, err := r.Lstat(rel)
	if err != nil {
		return nil, nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, nil, fs.ErrNotExist
	}
	f, err := r.Open(rel)
	if err != nil {
		return nil, nil, err
	}
	return f, info, nil
}
