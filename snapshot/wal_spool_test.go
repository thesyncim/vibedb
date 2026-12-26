package snapshot

import (
	"bytes"
	"encoding/binary"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestOversizedWALRecovery(t *testing.T) {
	root, id := t.TempDir(), strings.Repeat("b", 64)
	var w walLog
	if err := w.open(root, id); err != nil {
		t.Fatal(err)
	}
	defer w.f.Close()
	if err := w.appendRecord("", 0, []byte("previous")); err != nil {
		t.Fatal(err)
	}
	prev := w.pos
	data := bytes.Repeat([]byte{0x5a}, walMax+123)
	if err := w.appendRecord("", 0, data); err != nil {
		t.Fatal(err)
	}
	n := w.pos.End - prev.End
	r := walLog{pos: prev}
	if err := r.read(io.NewSectionReader(w.f, prev.End, n-1)); err != io.ErrUnexpectedEOF || r.pos != prev {
		t.Fatal("interrupted read", err)
	}
	if err := r.read(io.NewSectionReader(w.f, prev.End, n)); err != nil || r.blocks == nil {
		t.Fatal("retry", err)
	}
	r.advance()
	buf := make([]byte, len(data))
	if err := r.blocks.read(w.f, buf); err != nil || !bytes.Equal(buf, data) {
		t.Fatal("payload", err)
	}
	if r.pos != w.pos {
		t.Fatal("retry changed digest")
	}
	path := filepath.Join(root, id+".wal")
	if _, err := w.f.WriteAt([]byte{0}, prev.End+walHeader); err != nil {
		t.Fatal(err)
	}
	r.blocks.offset = walHeader
	if err := r.blocks.read(w.f, buf[:1]); err != errWAL {
		t.Fatal("changed block accepted", err)
	}
	var bad walLog
	err := bad.open(root, id)
	if bad.f != nil {
		bad.f.Close()
	}
	if err != errWAL {
		t.Fatal("corrupt frame", err)
	}
	if err := os.Truncate(path, w.pos.End-1); err != nil {
		t.Fatal(err)
	}
	var recovered walLog
	if err := recovered.open(root, id); err != nil {
		t.Fatal(err)
	}
	defer recovered.f.Close()
	info, err := recovered.f.Stat()
	if err != nil || info.Size() != prev.End || recovered.pos != prev {
		t.Fatal("torn frame", err, recovered.pos)
	}
}

func BenchmarkOversizedWALRead(b *testing.B) {
	var w walLog
	if err := w.open(b.TempDir(), strings.Repeat("c", 64)); err != nil {
		b.Fatal(err)
	}
	defer w.f.Close()
	base := w.pos
	if err := w.appendRecord("", 0, make([]byte, 25<<20)); err != nil {
		b.Fatal(err)
	}
	reader := io.NewSectionReader(w.f, 0, w.pos.End)
	var r walLog
	buf := make([]byte, walBlockSize)
	run := func() {
		r.pos = base
		if _, err := reader.Seek(0, 0); err != nil {
			b.Fatal(err)
		}
		if err := r.read(reader); err != nil {
			b.Fatal(err)
		}
		r.advance()
		for r.blocks.offset < r.blocks.limit {
			if err := r.blocks.read(w.f, buf[:min(len(buf), r.blocks.limit-r.blocks.offset)]); err != nil {
				b.Fatal(err)
			}
		}
	}
	run()
	b.SetBytes(w.pos.End)
	b.ReportAllocs()
	for b.Loop() {
		run()
	}
}

func TestStreamedMirrorTail(t *testing.T) {
	id := strings.Repeat("d", 64)
	root := t.TempDir()
	var src, dst walLog
	for _, p := range []struct {
		l    *walLog
		path string
	}{{&src, t.TempDir()}, {&dst, root}} {
		if err := p.l.open(p.path, id); err != nil {
			t.Fatal(err)
		}
		defer p.l.f.Close()
		if err := p.l.appendRecord("", 0, []byte("previous")); err != nil {
			t.Fatal(err)
		}
	}
	base := dst.pos
	if err := src.appendRecord("x.vjc.rjournal", 1024, make([]byte, 192<<10)); err != nil {
		t.Fatal(err)
	}
	frame := make([]byte, src.pos.End-base.End)
	if _, err := src.f.ReadAt(frame, base.End); err != nil {
		t.Fatal(err)
	}
	check := func(want int64) {
		t.Helper()
		info, err := dst.f.Stat()
		if err != nil || info.Size() != want || dst.pos != base {
			t.Fatal("unexpected mirror state", want, err, dst.pos)
		}
	}
	for _, n := range []int{walHeader, 64 << 10, 128 << 10, len(frame) - 32, len(frame) - 1} {
		if err := dst.readFrame(bytes.NewReader(frame[:n]), walReceive); err != io.ErrUnexpectedEOF {
			t.Fatal(n, err)
		}
		check(base.End)
	}
	for _, i := range []int{8, walHeader, 100 << 10, len(frame) - 1} {
		frame[i] ^= 1
		if err := dst.readFrame(bytes.NewReader(frame), walReceive); err != errWAL {
			t.Fatal(i, err)
		}
		check(base.End)
		frame[i] ^= 1
	}
	if err := dst.readFrame(bytes.NewReader(frame), walReceive); err != nil {
		t.Fatal(err)
	}
	check(src.pos.End - 32)
	// Simulate process loss after verification but before the trailer write.
	if err := dst.f.Close(); err != nil {
		t.Fatal(err)
	}
	var resumed walLog
	if err := resumed.open(root, id); err != nil {
		t.Fatal(err)
	}
	defer resumed.f.Close()
	if resumed.pos != base {
		t.Fatal("published incomplete frame")
	}
	if err := resumed.readFrame(bytes.NewReader(frame), walReceive); err != nil {
		t.Fatal(err)
	}
	if err := resumed.append(); err != nil {
		t.Fatal(err)
	}
	if resumed.pos != src.pos {
		t.Fatal("lost verified retry")
	}
	if err := resumed.f.Close(); err != nil {
		t.Fatal(err)
	}
	var verified walLog
	if err := verified.open(root, id); err != nil {
		t.Fatal(err)
	}
	defer verified.f.Close()
	if verified.pos != src.pos || cap(verified.buf) > 64<<10 {
		t.Fatal(verified.pos, cap(verified.buf))
	}
}

func BenchmarkMirrorFrame(b *testing.B) {
	var src walLog
	if err := src.open(b.TempDir(), strings.Repeat("d", 64)); err != nil {
		b.Fatal(err)
	}
	defer src.f.Close()
	base := src.pos
	if err := src.appendRecord("", 0, make([]byte, 25<<20)); err != nil {
		b.Fatal(err)
	}
	for _, mode := range []walReadMode{walReceive, walVerify} {
		b.Run([]string{"spool", "verify", "direct"}[mode], func(b *testing.B) {
			var dst walLog
			if err := dst.open(b.TempDir(), base.Base); err != nil {
				b.Fatal(err)
			}
			defer dst.f.Close()
			input := io.NewSectionReader(src.f, 0, src.pos.End)
			run := func() {
				dst.pos = base
				if mode != walVerify {
					if err := dst.f.Truncate(0); err != nil {
						b.Fatal(err)
					}
				}
				if _, err := input.Seek(0, 0); err != nil {
					b.Fatal(err)
				}
				if err := dst.readFrame(input, mode); err != nil {
					b.Fatal(err)
				}
				if mode == walVerify {
					dst.advance()
				} else {
					if err := dst.append(); err != nil {
						b.Fatal(err)
					}
				}
				if dst.pos != src.pos {
					b.Fatal(dst.pos)
				}
			}
			run()
			b.ReportAllocs()
			b.SetBytes(src.pos.End)
			for b.Loop() {
				run()
			}
		})
	}
}

func TestOversizedRestoreTrailer(t *testing.T) {
	db := openSource(t, "local")
	seed(t, db)
	p, _, _ := streamPair(t, db)
	base := p.Position()
	raw, err := os.ReadFile(filepath.Join(p.root, base.Base+".manifest"))
	if err != nil {
		t.Fatal(err)
	}
	m, err := parseSnapshot(base.Base, raw)
	if err != nil {
		t.Fatal(err)
	}
	// Reapply an unchanged region so a valid trailer yields a usable database.
	var frame []byte
	for _, entry := range m.Files {
		name, id := entry.Name, entry.Hash
		if !validJournal(name) {
			continue
		}
		f, err := os.Open(filepath.Join(p.root, blobName(id)))
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		buf := make([]byte, 32<<10)
		n, err := f.ReadAt(buf, 1024)
		if err != nil && err != io.EOF {
			t.Fatal(err)
		}
		if n == 0 {
			continue
		}
		entry := []byte{byte(len(name))}
		entry = binary.LittleEndian.AppendUint64(entry, 1024)
		entry = binary.LittleEndian.AppendUint64(entry, 0)
		entry = binary.LittleEndian.AppendUint32(entry, uint32(n))
		entry = append(entry, name...)
		entry = append(entry, buf[:n]...)
		frame = bytes.Repeat(entry, 1+walMax/len(entry))
		break
	}
	if err = p.log.appendRecord("", 0, frame); err != nil {
		t.Fatal(err)
	}
	pos := p.log.pos
	if err = Restore(p.root, pos.String(), filepath.Join(t.TempDir(), "valid")); err != nil {
		t.Fatal(err)
	}
	if _, err = p.log.f.WriteAt([]byte{pos.Digest[31] ^ 1}, pos.End-1); err != nil {
		t.Fatal(err)
	}
	parent := t.TempDir()
	if err = Restore(p.root, pos.String(), filepath.Join(parent, "invalid")); err != errWAL {
		t.Fatal(err)
	}
	if files, err := os.ReadDir(parent); err != nil || len(files) != 0 {
		t.Fatal(files, err)
	}
}
