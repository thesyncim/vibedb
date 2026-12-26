package snapshot

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"

	"github.com/thesyncim/vibedb/internal/imageblock"
)

// Only the first pull asks for a bundle. Once staging has begun an
// interrupted mirror can resume with individual content-addressed GETs.
const bundleHeader = "Vibedb-Bundle"
const manifestLimit = 4 << 20

func bundleHashes(m snapshotManifest) [][32]byte {
	hashes := make([][32]byte, 0, len(m.Files))
	for _, entry := range m.Files {
		hashes = append(hashes, entry.Hash)
	}
	slices.SortFunc(hashes, func(a, b [32]byte) int { return bytes.Compare(a[:], b[:]) })
	return slices.Compact(hashes)
}

func appendBlobName(dst []byte, h [32]byte) []byte {
	return append(hex.AppendEncode(dst, h[:]), ".blob"...)
}

func blobName(h [32]byte) string {
	var name [64 + len(".blob")]byte
	return string(appendBlobName(name[:0], h))
}

// Use the same regular-file check as the individual HTTP handler. Never
// follow a repository symlink to serve a private file.
func readBundleMetadata(path string, max int64) ([]byte, error) {
	f, size, err := openSizedObject(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if size <= 0 || size > max {
		return nil, errors.New("invalid snapshot metadata size")
	}
	b := make([]byte, size)
	_, err = io.ReadFull(f, b)
	return b, err
}

func serveBundle(ctx context.Context, w http.ResponseWriter, root string) error {
	raw, e := readBundleMetadata(filepath.Join(root, "CURRENT"), 64)
	if e != nil || !validSnapshotID(string(raw)) {
		return errors.New("invalid snapshot head")
	}
	id := string(raw)
	data, e := readBundleMetadata(filepath.Join(root, id+".manifest"), manifestLimit)
	if e != nil {
		return e
	}
	m, e := parseSnapshot(id, data)
	if e != nil {
		return e
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set(bundleHeader, "1")
	var header [68]byte
	copy(header[:], raw)
	binary.LittleEndian.PutUint32(header[64:], uint32(len(data)))
	if _, e = w.Write(header[:]); e != nil {
		return e
	}
	if _, e = w.Write(data); e != nil {
		return e
	}
	buf := imageblock.Borrow()
	defer buf.Release()
	for _, h := range bundleHashes(m) {
		if e = ctx.Err(); e != nil {
			return e
		}
		f, size, err := openSizedObject(filepath.Join(root, blobName(h)))
		if err != nil {
			return err
		}
		binary.LittleEndian.PutUint64(header[:8], uint64(size))
		_, err = w.Write(header[:8])
		if err == nil {
			var n int64
			n, err = io.CopyBuffer(struct{ io.Writer }{w}, struct{ io.Reader }{f}, buf[:])
			if err == nil && n != size {
				err = io.ErrUnexpectedEOF
			}
		}
		if err = errors.Join(err, f.Close()); err != nil {
			return err
		}
	}
	return nil
}

func receiveBundle(ctx context.Context, src io.Reader, root, stage string, fence func(string) error) (string, error) {
	var header [68]byte
	if _, e := io.ReadFull(src, header[:]); e != nil {
		return "", e
	}
	id := string(header[:64])
	n := binary.LittleEndian.Uint32(header[64:])
	if !validSnapshotID(id) || n == 0 || n > manifestLimit {
		return "", errors.New("invalid snapshot bundle header")
	}
	data := make([]byte, n)
	if _, e := io.ReadFull(src, data); e != nil {
		return "", e
	}
	m, e := parseSnapshot(id, data)
	if e != nil {
		return "", e
	}
	if e = os.Mkdir(stage, 0700); e != nil {
		return "", e
	}
	buf := imageblock.Borrow()
	defer buf.Release()
	path := filepath.Join(stage, "data")
	defer os.Remove(path)
	digest := sha256.New()
	for _, h := range bundleHashes(m) {
		if e = ctx.Err(); e != nil {
			return "", e
		}
		if _, e = io.ReadFull(src, header[:8]); e != nil {
			return "", e
		}
		size := int64(binary.LittleEndian.Uint64(header[:8]))
		if size < 0 {
			return "", errors.New("invalid bundle object length")
		}
		dst := filepath.Join(root, blobName(h))
		if _, e = os.Lstat(dst); !errors.Is(e, os.ErrNotExist) {
			return "", errors.New("unexpected existing snapshot object")
		}
		f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return "", err
		}
		digest.Reset()
		for size > 0 {
			b := buf[:min(size, int64(len(buf)))]
			if _, err = io.ReadFull(src, b); err != nil {
				break
			}
			if _, err = f.Write(b); err != nil {
				break
			}
			digest.Write(b)
			size -= int64(len(b))
		}
		if err == nil && [32]byte(digest.Sum(header[:0])) != h {
			err = errors.New("snapshot object checksum mismatch")
		}
		if err == nil {
			err = f.Sync()
		}
		if err = errors.Join(err, f.Close()); err != nil {
			return "", err
		}
		if err = os.Rename(path, dst); err != nil {
			return "", err
		}
	}
	if _, e = io.ReadFull(src, header[:1]); e != io.EOF {
		return "", errors.New("invalid snapshot bundle trailer")
	}
	if e = ctx.Err(); e != nil {
		return "", e
	}
	return id, publishFenced(root, id, data, fence)
}
