package gateway

import (
	"fmt"
	"net"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

func TestCatalogPinReleaseStripedDrainAndStress(t *testing.T) {
	h := NewCatalogHolder(testSnapshot(t, 1))
	old := h.pinCurrent()
	if !h.PublishNewer(testSnapshot(t, 2)) {
		t.Fatal("PublishNewer(2) failed")
	}
	st := h.DrainStatus(2)
	if st.ActiveOlderOperations != 1 || st.OldestActiveGeneration != 1 {
		t.Fatalf("DrainStatus = %+v, want 1 active at gen 1", st)
	}
	old.release()
	st = h.DrainStatus(2)
	if st.ActiveOlderOperations != 0 {
		t.Fatalf("DrainStatus after release = %+v, want 0 active", st)
	}

	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			for range 2000 {
				l := h.pinCurrent()
				l.release()
			}
		})
	}
	wg.Wait()
	if st := h.DrainStatus(2); st.ActiveOlderOperations != 0 {
		t.Fatalf("DrainStatus after stress = %+v, want 0 active", st)
	}
}

func TestStreamLiveColumnsSpillOver32(t *testing.T) {
	var q string
	for i := range 40 {
		if i > 0 {
			q += ", "
		}
		q += fmt.Sprintf("c%d", i)
	}
	q += ", c5, c39"
	sel, err := sqlast.Parse("SELECT " + q + " FROM t")
	if err != nil {
		t.Fatal(err)
	}
	got, ok := streamLiveColumnsInto(nil, sel, 0)
	if !ok || len(got) != 40 {
		t.Fatalf("got=%d ok=%v, want 40, true", len(got), ok)
	}
}

func TestMergeTempTableInfosShadowing(t *testing.T) {
	perm := make([]driver.TableInfo, 24)
	for i := range perm {
		perm[i] = driver.TableInfo{Name: fmt.Sprintf("t%02d", i)}
	}
	small := []driver.TableInfo{{Name: "t05"}, {Name: "tmp_a"}}
	got := mergeTempTableInfosList(perm, small)
	if len(got) != 25 {
		t.Fatalf("small len=%d, want 25", len(got))
	}
	big := make([]driver.TableInfo, 20)
	for i := range big {
		big[i] = driver.TableInfo{Name: fmt.Sprintf("t%02d", i)}
	}
	got = mergeTempTableInfosList(perm, big)
	if len(got) != 24 {
		t.Fatalf("big len=%d, want 24", len(got))
	}
}

func TestGatewayCatalogStreamClientZeroAllocs(t *testing.T) {
	t.Run("catalog_pin_release", func(t *testing.T) {
		h := NewCatalogHolder(testSnapshot(t, 1))
		allocs := testing.AllocsPerRun(200, func() {
			l := h.pinCurrent()
			l.release()
		})
		if allocs != 0 {
			t.Fatalf("allocs=%v, want 0", allocs)
		}
	})

	t.Run("client_take_put", func(t *testing.T) {
		c := NewClient(nil)
		defer c.Close()
		a, d := net.Pipe()
		defer a.Close()
		defer d.Close()
		var enc shardservice.FrameEncoder
		c.put("127.0.0.1:9001", a, enc)
		allocs := testing.AllocsPerRun(200, func() {
			conn, err := c.take("127.0.0.1:9001")
			if err != nil || conn.conn == nil {
				t.Fatalf("take: %v %v", conn, err)
			}
			c.put("127.0.0.1:9001", conn.conn, conn.enc)
		})
		if allocs != 0 {
			t.Fatalf("allocs=%v, want 0", allocs)
		}
	})

	t.Run("stream_live_columns_into", func(t *testing.T) {
		sel, err := sqlast.Parse("SELECT id, name, region, score, ts FROM orders WHERE region = 'us' AND score > 10 ORDER BY ts")
		if err != nil {
			t.Fatal(err)
		}
		var dst []string
		allocs := testing.AllocsPerRun(200, func() {
			var ok bool
			dst, ok = streamLiveColumnsInto(dst, sel, 0)
			if !ok || len(dst) != 5 {
				t.Fatalf("dst=%v ok=%v", dst, ok)
			}
		})
		if allocs != 0 {
			t.Fatalf("allocs=%v, want 0", allocs)
		}
	})
}
