package snapshot

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
)

// Use a cancelled request to end a follow stream after its initial flush.
// Request setup and the recorder's backing array are outside the timed loop.
func BenchmarkWALTransfer(b *testing.B) {
	w, _ := historyFixture(b, 65536)
	c := &Cursor{root: filepath.Dir(w.f.Name()), pos: w.pos}
	h := c.Handler("token")
	for _, follow := range []string{"0", "1"} {
		b.Run("follow="+follow, func(b *testing.B) {
			ctx, cancel := context.WithCancel(b.Context())
			cancel()
			req := httptest.NewRequestWithContext(ctx, "GET", "/wal?base="+w.pos.Base+"&start=0&follow="+follow, nil)
			req.Header.Set("Authorization", "Bearer token")
			rec := httptest.NewRecorder()
			rec.Body.Grow(int(w.pos.End))
			b.ReportAllocs()
			b.SetBytes(w.pos.End)
			for b.Loop() {
				rec.Body.Reset()
				h.ServeHTTP(rec, req)
				if rec.Code != 200 || int64(rec.Body.Len()) != w.pos.End {
					b.Fatal(rec.Code, rec.Body.Len())
				}
			}
		})
	}
}

func TestWALTransferBounds(t *testing.T) {
	data := bytes.Repeat([]byte("abcd"), 40000)
	var out bytes.Buffer
	if err := writeWALRange(&out, bytes.NewReader(data), 23, 140005); err != nil || !bytes.Equal(out.Bytes(), data[23:140005]) {
		t.Fatal(err, out.Len())
	}
	out.Reset()
	if err := writeWALRange(&out, bytes.NewReader(data[:45]), 23, 99); err != http.ErrAbortHandler || out.Len() != 0 {
		t.Fatal(err, out.Len())
	}
	if err := writeWALRange(&out, bytes.NewReader(data), 10, 10); err != nil || out.Len() != 0 {
		t.Fatal(err, out.Len())
	}
	if err := writeWALRange(shortWALWriter{}, bytes.NewReader(data), 0, 100); err != io.ErrShortWrite {
		t.Fatal(err)
	}
}

type shortWALWriter struct{}

func (shortWALWriter) Write(b []byte) (int, error) { return len(b) - 1, nil }
