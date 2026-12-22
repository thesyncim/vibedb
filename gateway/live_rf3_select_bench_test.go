package gateway

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"runtime/pprof"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

// wireCount counts the bytes the gateway receives from and writes to shards,
// TLS framing included.
type wireCount struct{ received, sent, writes atomic.Int64 }

type shardConn struct {
	net.Conn
	n *wireCount
}

func (c shardConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.n.received.Add(int64(n))
	return n, err
}

func (c shardConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	c.n.sent.Add(int64(n))
	c.n.writes.Add(1)
	return n, err
}

// BenchmarkLiveRF3Select runs whole SELECTs through PostgreSQL wire, a gateway
// and two RF3 shards. CPU comes from the profiler: shard-ns and gateway-ns are
// the samples of goroutines started for each side.
func BenchmarkLiveRF3Select(b *testing.B) {
	const rows = 4096
	var wire wireCount
	statuses := []string{"pending", "paid", "shipped", "delivered", "cancelled"}
	cluster := startLiveRF3BenchCluster(b, 2, func(c net.Conn) net.Conn { return shardConn{c, &wire} },
		"id, customer, status, amount, created, qty, ref", rows, func(q []byte, i int) []byte {
			created := time.Date(2025, 3, 1, 0, 0, i*37, 0, time.UTC).Format(time.RFC3339)
			return fmt.Appendf(q, "('k%08d',%d,'%s',%d.%02d,'%s',%d,'k%08d')", i, i*7919%997,
				statuses[i*31%len(statuses)], i*7%500, i%100, created, i%10, i*13%rows)
		})
	for _, query := range []struct {
		name, sql string
		rows      int
	}{
		{"point", "SELECT id, customer, status, amount, created, qty FROM messages WHERE id = 'k00001234'", 1},
		{"rows32", "SELECT id, customer, status, amount, created, qty FROM messages WHERE id >= 'k00001000' ORDER BY id LIMIT 32", 32},
		{"timestamps32", "SELECT created FROM messages WHERE id >= 'k00001000' ORDER BY id LIMIT 32", 32},
		{"lowcard32", "SELECT status FROM messages WHERE id >= 'k00001000' ORDER BY id LIMIT 32", 32},
		{"scan4096", "SELECT id, customer, status, amount, created, qty FROM messages", rows},
		{"filter", "SELECT id, customer, status, amount FROM messages WHERE qty = 3", 410},
		{"join", "SELECT a.id, b.status, b.amount FROM messages a JOIN messages b ON a.ref = b.id", rows},
		{"sort", "SELECT id, amount FROM messages ORDER BY amount DESC, id", rows},
		{"group", "SELECT status, COUNT(*), SUM(amount) FROM messages GROUP BY status", 5},
	} {
		b.Run(query.name, func(b *testing.B) {
			conn := openBenchPGWireConn(b, cluster.pgAddr)
			defer conn.close()
			run := func() {
				if got, err := conn.simpleQueryRows(query.sql); err != nil || got != query.rows {
					b.Fatalf("%d rows, %v; want %d", got, err, query.rows)
				}
			}
			for range 8 {
				run()
			}
			var profile bytes.Buffer
			latency := make([]time.Duration, 0, b.N)
			received, sent, writes := wire.received.Load(), wire.sent.Load(), wire.writes.Load()
			b.ReportAllocs()
			b.ResetTimer()
			if err := pprof.StartCPUProfile(&profile); err != nil {
				b.Fatal(err)
			}
			for range b.N {
				start := time.Now()
				run()
				latency = append(latency, time.Since(start))
			}
			b.StopTimer()
			pprof.StopCPUProfile()
			per := func(name string, total int64) { b.ReportMetric(float64(total)/float64(b.N), name) }
			per("wire-B/op", wire.received.Load()-received)
			per("request-B/op", wire.sent.Load()-sent)
			per("writes/op", wire.writes.Load()-writes)
			cpu, err := cpuByLabel(profile.Bytes(), "side")
			if err != nil {
				b.Fatal(err)
			}
			per("shard-cpu-ns/op", cpu["shard"])
			per("gateway-cpu-ns/op", cpu["gateway"])
			per("other-cpu-ns/op", cpu[""])
			slices.Sort(latency)
			b.ReportMetric(float64(latency[len(latency)/2]), "p50-ns")
			b.ReportMetric(float64(latency[len(latency)*99/100]), "p99-ns")
		})
	}
}

// cpuByLabel sums a CPU profile's nanoseconds by the value of one label.
func cpuByLabel(profile []byte, label string) (map[string]int64, error) {
	zr, err := gzip.NewReader(bytes.NewReader(profile))
	if err != nil {
		return nil, err
	}
	raw, err := io.ReadAll(zr)
	if err != nil {
		return nil, err
	}
	// Profile: 2 = Sample, 6 = string table. Sample: 2 = values, 3 = Label.
	// Label: 1 = key, 2 = string value.
	var names []string
	type sample struct{ key, value, ns uint64 }
	var samples []sample
	err = protoFields(raw, func(field int, n uint64, b []byte) error {
		switch field {
		case 6:
			names = append(names, string(b))
		case 2:

			at := len(samples)
			samples = append(samples, sample{})
			return protoFields(b, func(field int, n uint64, b []byte) error {
				switch field {
				case 2:
					if b == nil {
						samples[at].ns = n
						return nil
					}
					for len(b) != 0 {
						v, k := binary.Uvarint(b)
						if k <= 0 {
							return io.ErrUnexpectedEOF
						}
						samples[at].ns, b = v, b[k:]
					}
				case 3:
					return protoFields(b, func(field int, n uint64, _ []byte) error {
						switch field {
						case 1:
							samples[at].key = n
						case 2:
							samples[at].value = n
						}
						return nil
					})
				}
				return nil
			})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sums := map[string]int64{}
	for _, s := range samples {
		value := ""
		if s.key < uint64(len(names)) && names[s.key] == label && s.value < uint64(len(names)) {
			value = names[s.value]
		}
		sums[value] += int64(s.ns)
	}
	return sums, nil
}

func protoFields(b []byte, visit func(field int, n uint64, b []byte) error) error {
	for len(b) != 0 {
		tag, k := binary.Uvarint(b)
		if k <= 0 {
			return io.ErrUnexpectedEOF
		}
		b = b[k:]
		n, k := binary.Uvarint(b)
		if k <= 0 {
			return io.ErrUnexpectedEOF
		}
		b = b[k:]
		var data []byte
		switch tag & 7 {
		case 0:
		case 2:
			if n > uint64(len(b)) {
				return io.ErrUnexpectedEOF
			}
			data, b = b[:n:n], b[n:]
		default:
			return fmt.Errorf("profile wire type %d", tag&7)
		}
		if err := visit(int(tag>>3), n, data); err != nil {
			return err
		}
	}
	return nil
}
