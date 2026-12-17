package snapshot

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb"
)

type measuredResponse struct {
	http.ResponseWriter
	sent *atomic.Int64
}

func (m measuredResponse) Write(data []byte) (int, error) {
	n, err := m.ResponseWriter.Write(data)
	m.sent.Add(int64(n))
	return n, err
}

// Include the publisher's verification and both durable publications in
// the measured operation. The one-row application update is outside it.
func BenchmarkSnapshotLiveJournalMirror(b *testing.B) {
	s := openSource(b, "local")
	seed(b, s)
	seedLarge(b, s)
	root, dst := b.TempDir(), b.TempDir()
	var sent atomic.Int64
	h := Handler(root, "token")
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { h.ServeHTTP(measuredResponse{w, &sent}, r) }))
	defer server.Close()
	publish := liveCapture(b.Context(), s, root, true)
	remote := Source{URL: server.URL, Token: "token", Client: server.Client()}
	previous, err := publish()
	if err != nil {
		b.Fatal(err)
	}
	if _, err = remote.Save(b.Context(), dst); err != nil {
		b.Fatal(err)
	}
	initial := sent.Swap(0)
	b.ReportAllocs()
	var seq int
	for b.Loop() {
		b.StopTimer()
		seq++
		execSQL(b, s, fmt.Sprintf("UPDATE items SET kind = 'change-%d' WHERE id = 1", seq))
		b.StartTimer()
		id, e := publish()
		if e != nil || id == previous {
			b.Fatal(id, e)
		}
		if got, e := remote.Save(b.Context(), dst); e != nil || got != id {
			b.Fatal(got, e)
		}
		previous = id
	}
	b.ReportMetric(float64(initial), "initial-B")
	b.ReportMetric(float64(sent.Load())/float64(b.N), "response-B/op")
}

func seedLarge(b testing.TB, s vibedb.DB) {
	for base := 2; base < 10002; base += 50 {
		var q strings.Builder
		q.WriteString("INSERT INTO items (id,kind) VALUES ")
		for i := 0; i < 50; i++ {
			if i != 0 {
				q.WriteByte(',')
			}
			fmt.Fprintf(&q, "(%d,'kind-%d')", base+i, i)
		}
		execSQL(b, s, q.String())
	}
}
