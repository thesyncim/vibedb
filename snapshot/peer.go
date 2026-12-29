package snapshot

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/internal/imageblock"
	"github.com/thesyncim/vibemem/memlife"
)

const snapshotBlock = imageblock.Size

// Handler serves only published repository metadata and immutable objects. It never exposes the
// supervisor's state, private keys or temporary files via a file server.
func Handler(root, token string) http.Handler {
	auth := "Bearer " + token
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if token == "" || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte(auth)) != 1 {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		name := strings.TrimPrefix(r.URL.Path, "/")
		ext := filepath.Ext(name)
		if r.Method != "GET" || name != "CURRENT" && ((ext != ".manifest" && ext != ".blob") || !validSnapshotID(strings.TrimSuffix(name, ext))) {
			http.NotFound(w, r)
			return
		}
		if name == "CURRENT" && r.URL.RawQuery == "bundle=1" {
			if serveBundle(r.Context(), w, root) != nil {
				panic(http.ErrAbortHandler)
			}
			return
		}
		f, err := openSnapshotObject(filepath.Join(root, name))
		if err != nil {
			http.NotFound(w, r)
			return
		}
		defer f.Close()
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "application/octet-stream")
		if base := r.URL.Query().Get("base"); ext == ".blob" && validSnapshotID(base) {
			if prev, e := openSnapshotObject(filepath.Join(root, base+".blob")); e == nil {
				defer prev.Close()
				w.Header().Set("Vibedb-Delta", "1")
				if writeSnapshotDelta(r.Context(), w, f, prev) != nil {
					panic(http.ErrAbortHandler)
				}
				return
			}
		}
		if _, err = io.Copy(w, f); err != nil {
			panic(http.ErrAbortHandler)
		}
	})
}

func openSnapshotObject(path string) (*os.File, error) {
	f, _, err := openSizedObject(path)
	return f, err
}

func openSizedObject(path string) (*os.File, int64, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, 0, err
	}
	if !info.Mode().IsRegular() {
		return nil, 0, errors.New("invalid snapshot object")
	}
	f, err := os.Open(path)
	return f, info.Size(), err
}

// One ordered stream per changed file. Each frame carries an offset,
// length and payload. The zero-length trailer gives the new file size.
var deltaHeaders = memlife.NewPool[[12]byte](nil, nil)

func writeDeltaSpan(w io.Writer, frame *[12]byte, offset uint64, data []byte) error {
	binary.LittleEndian.PutUint64(frame[:], offset)
	binary.LittleEndian.PutUint32(frame[8:], uint32(len(data)))
	if _, err := w.Write(frame[:]); err != nil {
		return err
	}
	if len(data) != 0 {
		_, err := w.Write(data)
		return err
	}
	return nil
}

func writeSnapshotDelta(ctx context.Context, w io.Writer, next, base io.Reader) error {
	buf := imageblock.Borrow()
	defer buf.Release()
	prev := imageblock.Borrow()
	defer prev.Release()
	frame := deltaHeaders.Get()
	defer deltaHeaders.Put(frame)
	for off := uint64(0); ; {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, e := io.ReadFull(next, buf[:])
		if e != nil && e != io.EOF && e != io.ErrUnexpectedEOF {
			return e
		}
		m, err := io.ReadFull(base, prev[:n])
		if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
			return err
		}
		if n == 0 {
			return writeDeltaSpan(w, frame, off, nil)
		}
		if m == 0 {
			if err := writeDeltaSpan(w, frame, off, buf[:n]); err != nil {
				return err
			}
			off += uint64(n)
			continue
		}
		if !bytes.Equal(buf[:n], prev[:m]) {
			// Skip long equal spans using vectorized byte comparisons.
			// Coalesce dense changes, then trim the two boundary sectors.
			// Always transmit new bytes beyond EOF, including zeroes.
			const sector = 512
			equal := func(i int) bool {
				end := min(i+sector, n)
				return end <= m && bytes.Equal(buf[i:end], prev[i:end])
			}
			for i := 0; i < n; {
				if equal(i) {
					i += sector
					continue
				}
				start := i
				i += sector
				for i < n && !equal(i) {
					i += sector
				}
				end := min(i, n)
				for start < min(end, m) && buf[start] == prev[start] {
					start++
				}
				for end <= m && end > start && buf[end-1] == prev[end-1] {
					end--
				}
				// A page header and checksum often bracket unchanged
				// bytes. Compare the interior in bulk, then trim only
				// the two short boundary fields. Dense runs stay intact.
				if end <= m && end-start >= 128 && end-start <= sector {
					left, right := start+16, end-16
					if bytes.Equal(buf[left:right], prev[left:right]) {
						for left > start+1 && buf[left-1] == prev[left-1] {
							left--
						}
						for right < end-1 && buf[right] == prev[right] {
							right++
						}
						if err := writeDeltaSpan(w, frame, off+uint64(start), buf[start:left]); err != nil {
							return err
						}
						start = right
					}
				}
				if err := writeDeltaSpan(w, frame, off+uint64(start), buf[start:end]); err != nil {
					return err
				}
			}
		}
		off += uint64(n)
	}
}

func applySnapshotDelta(dst *os.File, src io.Reader, buf []byte) error {
	info, err := dst.Stat()
	if err != nil {
		return err
	}
	limit := info.Size()
	frame := deltaHeaders.Get()
	defer deltaHeaders.Put(frame)
	var end int64
	for {
		if _, err = io.ReadFull(src, frame[:]); err != nil {
			return err
		}
		off := int64(binary.LittleEndian.Uint64(frame[:]))
		n := int64(binary.LittleEndian.Uint32(frame[8:]))
		if off < end || off > limit || n > snapshotBlock || off+n < off {
			return errors.New("invalid snapshot delta")
		}
		if n == 0 {
			if _, err = io.ReadFull(src, frame[:1]); err != io.EOF {
				return errors.New("invalid snapshot trailer")
			}
			return dst.Truncate(off)
		}
		if _, err = io.ReadFull(src, buf[:n]); err != nil {
			return err
		}
		if _, err = dst.WriteAt(buf[:n], off); err != nil {
			return err
		}
		end = off + n
		limit = max(limit, end)
	}
}

type snapshotPeer struct {
	url, token string
	client     *http.Client
}

func (p snapshotPeer) get(ctx context.Context, name string) (*http.Response, error) {
	r, err := http.NewRequestWithContext(ctx, "GET", p.url+"/"+name, nil)
	if err != nil {
		return nil, err
	}
	r.Header.Set("Authorization", "Bearer "+p.token)
	resp, err := p.client.Do(r)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, fmt.Errorf("snapshot peer returned %d", resp.StatusCode)
	}
	return resp, nil
}

func (p snapshotPeer) metadata(ctx context.Context, name string, limit int64) ([]byte, error) {
	resp, err := p.get(ctx, name)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if int64(len(data)) > limit {
		return nil, errors.New("oversized snapshot metadata")
	}
	return data, err
}

// pull runs under the repository writer lock. After a crash, fully
// verified objects survive and an incomplete version remains invisible.
func (p snapshotPeer) pull(ctx context.Context, root string) (string, error) {
	return p.pullFenced(ctx, root, nil)
}
func (p snapshotPeer) pullFenced(ctx context.Context, root string, fence func(string) error) (string, error) {
	old, err := dbimage.ReadFile(filepath.Join(root, "CURRENT"), 64)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	var current []byte
	if errors.Is(err, os.ErrNotExist) {
		stage := filepath.Join(root, ".incoming")
		if _, e := os.Lstat(stage); errors.Is(e, os.ErrNotExist) {
			resp, e := p.get(ctx, "CURRENT?bundle=1")
			if e != nil {
				return "", e
			}
			if resp.Header.Get(bundleHeader) == "1" {
				defer resp.Body.Close()
				return receiveBundle(ctx, resp.Body, root, stage, fence)
			}
			current, e = io.ReadAll(io.LimitReader(resp.Body, 65))
			resp.Body.Close()
			if e != nil {
				return "", e
			}
		}
	}
	if current == nil {
		var e error
		current, e = p.metadata(ctx, "CURRENT", 64)
		if e != nil {
			return "", e
		}
	}
	id := string(current)
	if !validSnapshotID(id) {
		return "", errors.New("invalid remote snapshot ID")
	}
	var base snapshotManifest
	if err == nil {
		if !validSnapshotID(string(old)) {
			return "", errors.New("invalid local snapshot ID")
		}
		if bytes.Equal(old, current) {
			if fence != nil {
				return id, fence(id)
			}
			return id, nil
		}
		data, e := dbimage.ReadFile(filepath.Join(root, string(old)+".manifest"), manifestLimit)
		if e != nil {
			return "", e
		}
		base, e = parseSnapshot(string(old), data)
		if e != nil {
			return "", e
		}
	}
	data, err := p.metadata(ctx, id+".manifest", manifestLimit)
	if err != nil {
		return "", err
	}
	m, err := parseSnapshot(id, data)
	if err != nil {
		return "", err
	}
	// A deterministic private staging directory bounds leftovers after kills.
	stage := filepath.Join(root, ".incoming")
	if err = os.Mkdir(stage, 0700); errors.Is(err, os.ErrExist) {
		info, e := os.Lstat(stage)
		if e != nil || !info.IsDir() {
			return "", errors.New("invalid snapshot staging directory")
		}
	} else if err != nil {
		return "", err
	}
	buf := imageblock.Borrow()
	defer buf.Release()
	for _, entry := range m.Files {
		if err = ctx.Err(); err != nil {
			return "", err
		}
		if err = p.fetch(ctx, root, stage, entry.Hash, base.Files.Hash(entry.Name), buf[:]); err != nil {
			return "", err
		}
	}
	if err = ctx.Err(); err != nil {
		return "", err
	}
	return id, publishFenced(root, id, data, fence)
}

func (p snapshotPeer) fetch(ctx context.Context, root, stage string, hash, base [32]byte, buf []byte) error {
	name := blobName(hash)
	dst := filepath.Join(root, name)
	if got, err := dbimage.Digest(dst, buf); err == nil {
		if got != hash {
			return errors.New("corrupt local snapshot object")
		}
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if base != ([32]byte{}) {
		var queryBuf [64 + len(".blob") + len("?base=") + 64]byte
		q := append(queryBuf[:0], name...)
		q = append(q, "?base="...)
		q = hex.AppendEncode(q, base[:])
		name = string(q)
	}
	resp, err := p.get(ctx, name)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	path := filepath.Join(stage, "data")
	if err = os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	defer os.Remove(path)
	var f *os.File
	delta := resp.Header.Get("Vibedb-Delta") == "1"
	if delta {
		f, err = dbimage.StageCopy(filepath.Join(root, blobName(base)), path, buf)
	} else {
		f, err = os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	}
	if err != nil {
		return err
	}
	if delta {
		err = applySnapshotDelta(f, resp.Body, buf)
	} else {
		_, err = io.CopyBuffer(struct{ io.Writer }{f}, resp.Body, buf)
	}
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	got, err := dbimage.Digest(path, buf)
	if err != nil || got != hash {
		return errors.Join(err, errors.New("snapshot object checksum mismatch"))
	}
	return os.Rename(path, dst)
}
