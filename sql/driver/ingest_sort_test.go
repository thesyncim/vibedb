package driver

import (
	"bytes"
	"encoding/binary"
	"math/rand/v2"
	"testing"
)

// TestIngestSorterMergesRuns sorts records that spill into many runs and
// checks the order, the payloads and the count.
func TestIngestSorterMergesRuns(t *testing.T) {
	for _, runBytes := range []int{1 << 30, 4 << 10} {
		old := ingestSortRunLimit
		ingestSortRunLimit = runBytes
		var s ingestSorter
		s.reset(0)
		ingestSortRunLimit = old
		r := rand.New(rand.NewPCG(1, 2))
		const n = 20_000
		var key [8]byte
		for i := range n {
			binary.BigEndian.PutUint64(key[:], r.Uint64()%5000)
			pay := bytes.Repeat([]byte{byte(i)}, i%300)
			if err := s.add(key[:], pay); err != nil {
				t.Fatal(err)
			}
		}
		if runBytes < 1<<20 && len(s.runs) < 2 {
			t.Fatalf("%d runs, want several", len(s.runs))
		}
		if err := s.finish(); err != nil {
			t.Fatal(err)
		}
		var last []byte
		count := 0
		for {
			k, p, ok, err := s.next()
			if err != nil {
				t.Fatal(err)
			}
			if !ok {
				break
			}
			if bytes.Compare(k, last) < 0 {
				t.Fatalf("record %d out of order", count)
			}
			for _, b := range p {
				if b != p[0] {
					t.Fatalf("record %d payload damaged", count)
				}
			}
			last = append(last[:0], k...)
			count++
		}
		s.close()
		if count != n {
			t.Fatalf("read %d records, want %d", count, n)
		}
	}
}
