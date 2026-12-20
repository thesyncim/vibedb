package snapshot

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestPromotionMirrorReopen(t *testing.T) {
	db := twoTableDB(t)
	p, m, source := streamPair(t, db)
	base := p.Position()
	pair := func(i int, mirror *Cursor) Position {
		txPair(t, db, i)
		step(t, p)
		return step(t, mirror)
	}
	applied := pair(2, m)
	job := dbimage.Job{Phase: "prepared", CaughtUp: applied.String(), Online: base.String()}
	var changes JournalChanges
	if err := changes.VisitCheckpoint(m.root, base, applied, &job.JournalCheckpoint, func(string, []storeio.RecoveryBatchEntry) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := changes.Close(); err != nil {
		t.Fatal(err)
	}
	suffix := pair(3, m)
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(m.root, base.Base+".wal")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name      string
		end, flip int64
		want      Position
		reject    bool
	}{
		{"clean", suffix.End, -1, suffix, false},
		{"at_checkpoint", applied.End, -1, applied, false},
		{"short_header", applied.End + 3, -1, applied, false},
		{"torn_suffix", suffix.End - 1, -1, applied, false},
		{"missing_trailer", applied.End - 1, -1, Position{}, true},
		{"bad_trailer", suffix.End, applied.End - 1, Position{}, true},
		{"bad_suffix", suffix.End, applied.End + walHeader, Position{}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := bytes.Clone(raw[:tc.end])
			if tc.flip >= 0 {
				input[tc.flip] ^= 1
			}
			if err := os.WriteFile(path, input, 0600); err != nil {
				t.Fatal(err)
			}
			c, e := source.OpenPromotionCursor(t.Context(), m.root, &job)
			if c != nil {
				defer c.Close()
			}
			if tc.reject {
				if e == nil {
					t.Fatal("accepted damaged WAL")
				}
				if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, input) {
					t.Fatal("modified damaged WAL", err)
				}
				return
			}
			if e != nil {
				t.Fatal(e)
			}
			if c.Position() != tc.want {
				t.Fatal("unexpected position", c.Position(), tc.want)
			}
			info, err := os.Stat(path)
			if err != nil || info.Size() != tc.want.End {
				t.Fatal("wrong repaired length", err)
			}
			if _, err = c.CatchUp(t.Context()); err != nil || c.Position() != suffix {
				t.Fatal("catch-up", err, c.Position())
			}
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/wal?base="+base.Base+"&start=0", nil)
			req.Header.Set("Authorization", "Bearer key")
			c.Handler("key").ServeHTTP(rec, req)
			if rec.Code != http.StatusNotFound {
				t.Fatal("served private prefix", rec.Code)
			}
		})
	}
	// A trusted applied cut can outlive an unreadable old payload. A stale
	// checkpoint, ordinary follower or restore still has to verify that payload.
	raw[walHeader] ^= 1
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	c, err := source.OpenPromotionCursor(t.Context(), m.root, &job)
	if err != nil {
		t.Fatal(err)
	}
	if c.Position() != suffix {
		t.Fatal(c.Position())
	}
	pair(4, c)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(t.TempDir(), "bad-restore")
	if err := Restore(m.root, suffix.String(), dst); err == nil {
		t.Fatal("restore skipped prefix verification")
	}
	if _, err := os.Lstat(dst); !os.IsNotExist(err) {
		t.Fatal("published corrupt restore", err)
	}
	job.JournalCheckpoint[1] ^= 1
	if c, err := source.OpenPromotionCursor(t.Context(), m.root, &job); err == nil {
		c.Close()
		t.Fatal("trusted stale checkpoint")
	}
	if c, err := source.OpenCursor(t.Context(), m.root); err == nil {
		c.Close()
		t.Fatal("ordinary cursor skipped corruption")
	}
}

func BenchmarkPromotionMirrorOpen(b *testing.B) {
	w, base := historyFixture(b, 13<<20)
	root := filepath.Dir(w.f.Name())
	applied := w.pos
	if err := w.appendRecord("", 0, make([]byte, 4096)); err != nil {
		b.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		start Position
	}{{"full", Position{}}, {"checkpoint", applied}} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				var l walLog
				if err := l.openAfter(root, base.Base, tc.start); err != nil {
					b.Fatal(err)
				}
				if err := l.f.Close(); err != nil || l.pos != w.pos {
					b.Fatal(err, l.pos)
				}
			}
		})
	}
}
