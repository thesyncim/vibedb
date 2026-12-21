package storeio

import (
	"bytes"
	"os"
	"testing"

	"github.com/thesyncim/vibedb/internal/benchalloc"
)

func foldedJournal(t testing.TB) (*RecoveryJournal, RecoveryPosition, []byte) {
	t.Helper()
	r, p, data := imageBatchFixture(t, 1)
	path := r.file.Name()
	next, err := p.NextCommit(data[:512], p.Header)
	if err != nil {
		t.Fatal(err)
	}
	if err = r.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	r, err = OpenRecoveryJournal(f)
	if err != nil {
		f.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	if err = r.Recycle(r.LiveEndGeneration(), false); err != nil {
		t.Fatal(err)
	}
	return r, next, data[512:]
}

func TestImageRecoverFold(t *testing.T) {
	for _, name := range []string{"intact", "truncated", "corrupt", "different", "new-write", "other-store", "wrong-generation", "another-recycle"} {
		t.Run(name, func(t *testing.T) {
			r, p, data := foldedJournal(t)
			var s ImageSplit
			defer s.Close()
			switch name {
			case "truncated":
				if err := r.file.Truncate(int64(p.FileOffset()) + 512); err != nil {
					t.Fatal(err)
				}
			case "corrupt", "different":
				data[RecoveryJournalRecordPrefixSize+RecoveryBatchEntryHeaderSize] ^= 1
				if name == "different" {
					rewriteBatchGeneration(data, p.Generation+1)
					if _, err := p.NextCommit(data[:512], p.Header); err != nil {
						t.Fatal("invalid substitute", err)
					}
				}
				if _, err := r.file.WriteAt(data, int64(p.FileOffset())); err != nil {
					t.Fatal(err)
				}
			case "new-write":
				if _, err := r.AppendBatch(r.LiveEndGeneration()+1, []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("x"), Value: []byte("new")}}); err != nil {
					t.Fatal(err)
				}
			case "other-store":
				p.Header.StoreID[0] ^= 1
			case "wrong-generation":
				p.Generation++
			case "another-recycle":
				if err := r.Recycle(r.LiveEndGeneration()+1, false); err != nil {
					t.Fatal(err)
				}
			}
			var buf [RecoveryJournalHeaderSize]byte
			if ok := s.RecoverFold(r, p, buf[:]); ok != (name == "intact") {
				t.Fatal("recovered", ok)
			}
			if name != "intact" {
				return
			}
			s.Acknowledge(p)
			var d ImageDelta
			next, err := s.Append(&d, r, "items", p, p, TxnMarkerHeader{})
			if err != nil || next.Sequence != r.Position().Sequence {
				t.Fatal(next, err)
			}
			_, off, _, raw, err := d.Take()
			if err != nil || off != p.FileOffset() || len(d) != 0 || !bytes.Equal(raw, data) {
				t.Fatal("incorrect folded suffix", err)
			}
		})
	}
}

func BenchmarkImageRecoverFold(b *testing.B) {
	r, p, _ := foldedJournal(b)
	var buf [RecoveryJournalHeaderSize]byte
	b.Run("cold", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var s ImageSplit
			if !s.RecoverFold(r, p, buf[:]) {
				b.Fatal("missing suffix")
			}
			s.Close()
		}
	})
	b.Run("reuse", func(b *testing.B) {
		var s ImageSplit
		defer s.Close()
		if !s.RecoverFold(r, p, buf[:]) {
			b.Fatal("missing suffix")
		}
		benchalloc.Run(b, true, func() {
			s.raw = s.raw[:0]
			s.windows = s.windows[:0]
			if !s.RecoverFold(r, p, buf[:]) {
				b.Fatal("missing suffix")
			}
		})
	})
}

func BenchmarkImageOpeningScan(b *testing.B) {
	r, _, data := imageBatchFixture(b, 256)
	b.SetBytes(int64(len(data)))
	benchalloc.Run(b, true, func() {
		if err := r.scanTail(); err != nil {
			b.Fatal(err)
		}
	})
}
