package jobs

import (
	"archive/tar"
	"errors"
	"io"
	"io/fs"
	"os"
	"time"
)

// Artifacts live on local disk under the job's directory, one subdirectory per
// declared output, bind-mounted into the container. Containers control their
// contents, so every read goes through os.Root (no escaping via symlinks or
// "..") and only regular files and directories are ever served.

// Artifact is one file in a job's artifact tree.
type Artifact struct {
	Path    string    `json:"path"`
	Size    int64     `json:"size"`
	ModTime time.Time `json:"mod_time"`
}

// walkArtifacts calls fn for every regular file under root, with paths
// relative to root. A missing root means no artifacts.
func walkArtifacts(root string, fn func(fsys fs.FS, path string, info fs.FileInfo) error) error {
	r, err := os.OpenRoot(root)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer r.Close()
	fsys := r.FS()
	return fs.WalkDir(fsys, ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.Type().IsRegular() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		return fn(fsys, p, info)
	})
}

func listArtifacts(root string) ([]Artifact, error) {
	out := []Artifact{}
	err := walkArtifacts(root, func(_ fs.FS, p string, info fs.FileInfo) error {
		out = append(out, Artifact{Path: p, Size: info.Size(), ModTime: info.ModTime().UTC()})
		return nil
	})
	return out, err
}

func writeArtifactTar(root string, tw *tar.Writer) error {
	err := walkArtifacts(root, func(fsys fs.FS, p string, info fs.FileInfo) error {
		f, err := fsys.Open(p)
		if err != nil {
			return err
		}
		defer f.Close()
		hdr := &tar.Header{
			Typeflag: tar.TypeReg,
			Name:     p,
			Size:     info.Size(),
			Mode:     int64(info.Mode().Perm()),
			ModTime:  info.ModTime(),
		}
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		_, err = io.CopyN(tw, f, info.Size())
		return err
	})
	if cerr := tw.Close(); err == nil {
		err = cerr
	}
	return err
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
