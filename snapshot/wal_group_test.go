package snapshot

import (
	"bytes"
	"os"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestDirectGroupRecovery(t *testing.T) {
	root, id := t.TempDir(), strings.Repeat("a", 64)
	var w walLog
	if err := w.open(root, id); err != nil {
		t.Fatal(err)
	}
	if err := w.appendRecord("", 0, []byte("previous")); err != nil {
		t.Fatal(err)
	}
	prev := w.pos
	data := bytes.Repeat([]byte{7}, walMax+100)
	start := func(l *walLog) {
		if err := l.BeginGroup(len(data), data[:100]); err != nil {
			t.Fatal(err)
		}
		if err := l.WriteGroup(data[100:1024]); err != nil {
			t.Fatal(err)
		}
	}
	start(&w)
	if err := w.f.Close(); err != nil {
		t.Fatal(err)
	}
	var l walLog
	if err := l.open(root, id); err != nil {
		t.Fatal(err)
	}
	defer l.f.Close()
	check := func() {
		st, err := l.f.Stat()
		if err != nil || st.Size() != prev.End || l.pos != prev || l.staging() {
			t.Fatal(st, err, l.pos)
		}
	}
	check()
	start(&l)
	if err := l.finishGroup(); err != errWAL {
		t.Fatal(err)
	}
	check()
	start(&l)
	if err := l.WriteGroup(data); err != errWAL {
		t.Fatal(err)
	}
	if err := l.abortGroup(os.ErrInvalid); err != os.ErrInvalid {
		t.Fatal(err)
	}
	check()
	start(&l)
	if err := l.WriteGroup(data[1024:]); err != nil {
		t.Fatal(err)
	}
	if err := l.appendRecord("", 0, nil); err != nil {
		t.Fatal(err)
	}
	if err := w.open(root, id); err != nil {
		t.Fatal(err)
	}
	defer w.f.Close()
	if w.staging() || w.pos != l.pos || w.pos.End != prev.End+int64(len(data))+82 {
		t.Fatal(l.pos, w.pos)
	}
}

func BenchmarkPublisherGroup(b *testing.B) {
	data := make([]byte, 25<<19)
	for _, direct := range []bool{false, true} {
		label := "spool"
		if direct {
			label = "direct"
		}
		b.Run(label, func(b *testing.B) {
			var w walLog
			if err := w.open(b.TempDir(), strings.Repeat("c", 64)); err != nil {
				b.Fatal(err)
			}
			defer w.f.Close()
			base := w.pos
			run := func() error {
				if err := w.f.Truncate(0); err != nil {
					return err
				}
				w.pos = base
				if direct {
					if err := w.BeginGroup(len(data)*2, nil); err != nil {
						return err
					}
					for range 2 {
						if err := w.WriteGroup(data); err != nil {
							return err
						}
					}
					return w.appendRecord("", 0, nil)
				}
				s, err := storeio.NewImageSpool()
				if err != nil {
					b.Skip(err)
				}
				defer s.Close()
				for i := range 2 {
					if err = s.WriteAt(data, int64(i*len(data))); err != nil {
						return err
					}
				}
				raw, err := s.Map(2 * len(data))
				if err != nil {
					return err
				}
				return w.appendRecord("", 0, raw)
			}
			if err := run(); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.SetBytes(int64(2 * len(data)))
			for b.Loop() {
				if err := run(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
