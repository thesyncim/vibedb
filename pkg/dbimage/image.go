// Package dbimage transfers closed checkpoint files between private staging
// directories. The caller owns the source lock and the publication decision.
package dbimage

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

type File struct {
	Path   string
	Digest [32]byte
	Rows   uint64
}

// ReadFile reads bounded, nonempty bootstrap metadata.
func ReadFile(path string, max int) ([]byte, error) { return ReadInto(path, max, nil) }

func metadataBuffer(dst []byte, n int) []byte {
	if cap(dst) < n {
		return make([]byte, n)
	}
	return dst[:n:n]
}

// Install never links writable files. A matching destination is reusable
// after interruption. A conflicting file is never silently overwritten.
func (f File) Install(dst string, buf []byte) error {
	if got, err := Digest(dst, buf); err == nil {
		if got != f.Digest {
			return fmt.Errorf("conflicting image file %s", dst)
		}
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	dir := filepath.Dir(dst)
	tmp, err := os.MkdirTemp(dir, ".image-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	path := filepath.Join(tmp, "data")
	out, err := StageCopy(f.Path, path, buf)
	if err != nil {
		return err
	}
	if err = errors.Join(err, out.Sync(), out.Close()); err != nil {
		return err
	}
	got, err := Digest(out.Name(), buf)
	if err != nil || got != f.Digest {
		return errors.Join(err, errors.New("image checksum mismatch"))
	}
	if err = os.Rename(out.Name(), dst); err != nil {
		return err
	}
	return SyncDir(dir)
}

// StageCopy opens a private mutable copy for patching. The caller must
// supply an absent path in an exclusively owned staging directory, verify
// the final digest, sync and close before publishing, and clean up on error.
func StageCopy(src, path string, buf []byte) (*os.File, error) {
	info, err := os.Lstat(src)
	if err != nil || !info.Mode().IsRegular() {
		return nil, errors.Join(errors.New("invalid image source"), err)
	}
	in, err := os.Open(src)
	if err != nil {
		return nil, err
	}
	defer in.Close()
	copied := clone(in, path)
	flags := os.O_RDWR
	if !copied {
		flags |= os.O_CREATE | os.O_TRUNC
	}
	out, err := os.OpenFile(path, flags, 0600)
	if err != nil {
		return nil, err
	}
	if copied {
		err = out.Chmod(0600)
	} else {
		_, err = io.CopyBuffer(struct{ io.Writer }{out}, struct{ io.Reader }{in}, buf)
	}
	if err != nil {
		return nil, errors.Join(err, out.Close())
	}
	return out, nil
}
