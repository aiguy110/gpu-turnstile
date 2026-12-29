package node

import (
	"archive/tar"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"syscall"
	"time"
)

// Containers control what is in their output directories, so every read and
// write below goes through os.Root (no escaping via symlinks or "..") and only
// regular files are ever touched.

// WalkFiles calls fn for every regular file under root, with paths relative
// to root. A missing root has no files. An unreadable directory ends the walk
// with its error unless skip is set, which then receives it instead.
func WalkFiles(root string, skip func(path string, err error), fn func(fsys fs.FS, path string, info fs.FileInfo) error) error {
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
			if skip != nil && errors.Is(err, fs.ErrPermission) {
				skip(p, err)
				return nil
			}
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

// WriteTar writes every regular file under root to w. Files it may not read
// end it with an error unless skip is set, which then receives them instead.
func WriteTar(root string, w io.Writer, skip func(path string, err error)) error {
	tw := tar.NewWriter(w)
	err := WalkFiles(root, skip, func(fsys fs.FS, p string, info fs.FileInfo) error {
		f, err := fsys.Open(p)
		if err != nil {
			if skip != nil && errors.Is(err, fs.ErrPermission) {
				skip(p, err)
				return nil
			}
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
	if err != nil {
		return err // without the trailer, so the reader sees a truncated archive
	}
	return tw.Close()
}

// ExtractTar writes the regular files of the archive r into the existing
// directory dir, readable by this user whatever their mode was.
func ExtractTar(dir string, r io.Reader) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	tr := tar.NewReader(r)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			// Read to the end of the stream: a cut one fails here.
			_, err := io.Copy(io.Discard, r)
			return err
		}
		if err != nil {
			return err
		}
		if hdr.Typeflag != tar.TypeReg {
			return fmt.Errorf("archive entry %q is not a regular file", hdr.Name)
		}
		if err := root.MkdirAll(path.Dir(hdr.Name), 0o755); err != nil {
			return err
		}
		f, err := root.OpenFile(hdr.Name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, hdr.FileInfo().Mode().Perm()|0o600)
		if err != nil {
			return err
		}
		_, err = io.Copy(f, tr)
		if cerr := f.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return err
		}
		if err := root.Chtimes(hdr.Name, time.Time{}, hdr.ModTime); err != nil {
			return err
		}
	}
}

// ShareTree makes everything in dir writable for a container, whichever user it
// runs as: files this user received replace ones the container wrote itself.
func ShareTree(dir string) error {
	root, err := os.OpenRoot(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer root.Close()
	return fs.WalkDir(root.FS(), ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		switch {
		case d.IsDir():
			return root.Chmod(p, 0o777)
		case d.Type().IsRegular():
			info, err := d.Info()
			if err != nil {
				return err
			}
			return root.Chmod(p, info.Mode().Perm()|0o666)
		}
		return nil
	})
}

// DiskFree returns the bytes this user can still write to dir's filesystem.
func DiskFree(dir string) (uint64, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil {
		return 0, err
	}
	return uint64(st.Bavail) * uint64(st.Bsize), nil
}
