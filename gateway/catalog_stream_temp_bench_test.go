package gateway

import (
	"fmt"
	"net"
	"testing"

	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

func benchCatalogHolder(b *testing.B) *CatalogHolder {
	b.Helper()
	return NewCatalogHolder(testSnapshot(b, 1))
}

func BenchmarkCatalogPinReleaseParallel(b *testing.B) {
	h := benchCatalogHolder(b)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			l := h.pinCurrent()
			l.release()
		}
	})
}

func BenchmarkClientTakePut(b *testing.B) {
	c := NewClient(nil)
	defer c.Close()
	a, d := net.Pipe()
	defer a.Close()
	defer d.Close()
	var enc shardservice.FrameEncoder
	c.put("127.0.0.1:9001", a, enc)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		conn, err := c.take("127.0.0.1:9001")
		if err != nil || conn.conn == nil {
			b.Fatalf("take: %v %v", conn, err)
		}
		c.put("127.0.0.1:9001", conn.conn, conn.enc)
	}
}

func BenchmarkClientTakePutParallel(b *testing.B) {
	c := NewClientWithOptions(nil, ClientOptions{MaxIdleConnections: 64, MaxIdleConnectionsPerEndpoint: 64})
	defer c.Close()
	addrs := []string{"127.0.0.1:9001", "127.0.0.1:9002", "127.0.0.1:9003", "127.0.0.1:9004"}
	var enc shardservice.FrameEncoder
	for i := range 32 {
		a, d := net.Pipe()
		b.Cleanup(func() { _ = a.Close(); _ = d.Close() })
		c.put(addrs[i%len(addrs)], a, enc)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			addr := addrs[i&3]
			i++
			conn, err := c.take(addr)
			if err != nil {
				b.Fatal(err)
			}
			if conn.conn != nil {
				c.put(addr, conn.conn, conn.enc)
			}
		}
	})
}

func BenchmarkStreamLiveColumns(b *testing.B) {
	sel, err := sqlast.Parse("SELECT id, name, region, score, ts FROM orders WHERE region = 'us' AND score > 10 ORDER BY ts")
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		cols, ok := streamLiveColumns(sel, 0)
		if !ok || len(cols) != 5 {
			b.Fatalf("cols=%v ok=%v", cols, ok)
		}
	}
}

func BenchmarkStreamLiveColumnsInto(b *testing.B) {
	sel, err := sqlast.Parse("SELECT id, name, region, score, ts FROM orders WHERE region = 'us' AND score > 10 ORDER BY ts")
	if err != nil {
		b.Fatal(err)
	}
	var dst []string
	var ok bool
	dst, ok = streamLiveColumnsInto(dst, sel, 0)
	if !ok || len(dst) != 5 {
		b.Fatalf("cols=%v ok=%v", dst, ok)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		dst, ok = streamLiveColumnsInto(dst, sel, 0)
		if !ok || len(dst) != 5 {
			b.Fatalf("cols=%v ok=%v", dst, ok)
		}
	}
}

func BenchmarkMergeTempTableInfos(b *testing.B) {
	perm := make([]driver.TableInfo, 32)
	for i := range perm {
		perm[i] = driver.TableInfo{Name: fmt.Sprintf("tbl_%02d", i)}
	}
	temp := []driver.TableInfo{
		{Name: "tbl_03"},
		{Name: "tbl_17"},
		{Name: "tmp_work"},
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		merged := mergeTempTableInfosList(perm, temp)
		if len(merged) != 33 {
			b.Fatalf("len=%d", len(merged))
		}
	}
}

func BenchmarkChildRow(b *testing.B) {
	key := []byte("orders\x0000000042")
	doc := []byte(`{"id":42,"customer_id":7,"total":12345,"status":"paid","region":"us-east"}`)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		r := childRow(1, key, doc, len("orders"))
		if len(r.pk) == 0 {
			b.Fatal("empty pk")
		}
	}
}
