package durable

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibejson"
)

func structuralVJCBenchCorpora(n int) []struct {
	name string
	doc  func(int) []byte
} {
	hosts := []string{"api.example.com", "cdn.vibedb.io", "auth.internal.net", "metrics.prod.local"}
	endpoints := []string{"/v1/users/profile", "/v2/orders/checkout", "/assets/js/bundle.min.js", "/api/events/ingest", "/healthz/ready"}
	agents := []string{
		"Mozilla/5.0 (Macintosh; Intel Mac OS X 14_7) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
		"Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/130.0.0.0 Safari/537.36",
		"curl/8.7.1 (darwin24.0) libcurl/8.7.1 OpenSSL/3.3.2 zlib/1.3.1",
	}
	return []struct {
		name string
		doc  func(int) []byte
	}{
		{"small_uniform", func(i int) []byte {
			return fmt.Appendf(nil, `{"id":%d,"k":"v%05d","n":%d}`, i, i%10, i*3)
		}},
		{"api_uniform", func(i int) []byte {
			return fmt.Appendf(nil,
				`{"account_id":%d,"amount":%d,"city":"city-%02d","country":"US","created_at":"2026-01-01T00:00:00Z","currency":"USD","description":"payment transaction for order number %08d processed cleanly","device":"ios-app-v4","email":"user%06d@example.com","env":"prod","fee":%d,"id":%d,"ip":"10.0.%d.%d","merchant":"merchant-%03d","method":"card","note":"automated billing cycle settlement record","order_id":"ord-%08d","region":"us-east-1","retries":%d,"settled":true,"source":"api","status":"ok","tenant":"acme-corp","tier":"pro","trace_id":"tr-%012d","user_agent":"Mozilla/5.0 (compatible)","version":2}`,
				i%100, 1000+i*17, i%20, i, i%500, i%15, i, (i/256)%256, i%256, i%50, i, i%3, i)
		}},
		{"wide_uniform", func(i int) []byte {
			rng := rand.New(rand.NewSource(int64(99 + i)))
			var b bytes.Buffer
			fmt.Fprintf(&b, `{"id":%d`, i)
			for k := range 40 {
				fmt.Fprintf(&b, `,"f%02d":%d`, k, rng.Intn(100000))
			}
			b.WriteByte('}')
			return b.Bytes()
		}},
		{"opt24", func(i int) []byte {
			rng := rand.New(rand.NewSource(int64(42 + i)))
			var b bytes.Buffer
			fmt.Fprintf(&b, `{"id":%d`, i)
			for k := range 24 {
				if rng.Intn(2) == 0 {
					fmt.Fprintf(&b, `,"k%02d":"v%05d"`, k, rng.Intn(100000))
				}
			}
			b.WriteByte('}')
			return b.Bytes()
		}},
		{"data_keys", func(i int) []byte {
			rng := rand.New(rand.NewSource(int64(7 + i)))
			return fmt.Appendf(nil, `{"id":%d,"k%03d":%d,"t":%d}`, i, rng.Intn(1000), rng.Intn(1000), i%5)
		}},
		{"mixed_api", func(i int) []byte {
			rng := rand.New(rand.NewSource(int64(123 + i)))
			var b bytes.Buffer
			fmt.Fprintf(&b, `{"id":%d`, i)
			if rng.Intn(2) == 0 {
				fmt.Fprintf(&b, `,"a":"val-%d"`, rng.Intn(20))
			}
			if rng.Intn(3) != 0 {
				fmt.Fprintf(&b, `,"b":%d`, rng.Intn(1000))
			}
			if rng.Intn(2) == 0 {
				fmt.Fprintf(&b, `,"c":%t`, rng.Intn(2) == 0)
			}
			b.WriteByte('}')
			return b.Bytes()
		}},
		{"timestamp_ms", func(i int) []byte {
			sec := (i * 17) % 60
			min := ((i * 17) / 60) % 60
			hr := ((i * 17) / 3600) % 24
			day := 1 + ((i * 17) / 86400)
			ms := (i * 137) % 1000
			return fmt.Appendf(nil, `{"id":%d,"ts":"2026-01-%02dT%02d:%02d:%02d.%03dZ"}`, i, day, hr, min, sec, ms)
		}},
		{"uuid", func(i int) []byte {
			rng := rand.New(rand.NewSource(int64(1000 + i)))
			u := fmt.Sprintf("%08x-%04x-4%03x-a%03x-%012x", rng.Uint32(), rng.Uint32()&0xffff, rng.Uint32()&0xfff, rng.Uint32()&0xfff, rng.Uint64()&0xffffffffffff)
			return fmt.Appendf(nil, `{"id":%d,"uid":"%s"}`, i, u)
		}},
		{"ipv4", func(i int) []byte {
			return fmt.Appendf(nil, `{"id":%d,"ip":"%d.%d.%d.%d"}`, i, 10+(i%200), (i*7)%256, (i*13)%256, (i*29)%256)
		}},
		{"urls", func(i int) []byte {
			rng := rand.New(rand.NewSource(int64(2000 + i)))
			return fmt.Appendf(nil, `{"id":%d,"url":"https://%s%s?req=%08x&ts=%d"}`, i, hosts[i%len(hosts)], endpoints[rng.Intn(len(endpoints))], rng.Uint32(), 1700000000+i)
		}},
		{"emails", func(i int) []byte {
			return fmt.Appendf(nil, `{"id":%d,"email":"user.%06d@%s"}`, i, i, hosts[i%len(hosts)])
		}},
		{"user_agents", func(i int) []byte {
			rng := rand.New(rand.NewSource(int64(3000 + i)))
			return fmt.Appendf(nil, `{"id":%d,"ua":"%s rid=%08x"}`, i, agents[i%len(agents)], rng.Uint32())
		}},
	}
}

func TestStructuralVJCCorpus(t *testing.T) {
	const n = 4096
	for _, tc := range structuralVJCBenchCorpora(n) {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), tc.name+".vjc")
			f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
			if err != nil {
				t.Fatal(err)
			}
			col, err := Create(f, Options{Durability: DurabilityBufferedVisible})
			if err != nil {
				f.Close()
				t.Fatal(err)
			}
			rawBytes := 0
			for base := 0; base < n; base += 64 {
				end := min(base+64, n)
				if err := col.Update(func(b *WriteBatch) error {
					for i := base; i < end; i++ {
						doc := tc.doc(i)
						rawBytes += len(doc)
						if err := b.Put(fmt.Appendf(nil, "k%08d", i), doc); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					_ = col.Close()
					_ = f.Close()
					t.Fatal(err)
				}
			}
			if _, err := col.CompactOnline(); err != nil {
				_ = col.Close()
				_ = f.Close()
				t.Fatal(err)
			}
			if err := col.Flush(); err != nil {
				_ = col.Close()
				_ = f.Close()
				t.Fatal(err)
			}
			info, err := f.Stat()
			if err != nil {
				_ = col.Close()
				_ = f.Close()
				t.Fatal(err)
			}
			// Verify round-trip scan + point read.
			snap, err := col.Snapshot()
			if err != nil {
				_ = col.Close()
				_ = f.Close()
				t.Fatal(err)
			}
			seen := 0
			if err := snap.RangeRaw(func(k, v []byte) error {
				seen++
				return nil
			}); err != nil {
				_ = snap.Close()
				_ = col.Close()
				_ = f.Close()
				t.Fatal(err)
			}
			if seen != n {
				_ = snap.Close()
				_ = col.Close()
				_ = f.Close()
				t.Fatalf("scanned %d rows, want %d", seen, n)
			}
			var ptBuf []byte
			ptKey := fmt.Appendf(nil, "k%08d", n/2)
			ptVal, ok, err := snap.AppendRaw(ptBuf[:0], ptKey)
			wantPt, wErr := vibejson.AppendCanonicalize(nil, tc.doc(n/2))
			if err != nil || wErr != nil || !ok || !bytes.Equal(ptVal, wantPt) {
				_ = snap.Close()
				_ = col.Close()
				_ = f.Close()
				t.Fatalf("point read mismatch: ok=%v err=%v got=%s want=%s", ok, err, ptVal, wantPt)
			}
			_ = snap.Close()
			if err := col.Close(); err != nil {
				_ = f.Close()
				t.Fatal(err)
			}
			if report, err := Verify(f); err != nil || !report.OK() {
				_ = f.Close()
				t.Fatalf("Verify failed: err=%v findings=%+v", err, report.Findings)
			}
			_ = f.Close()
			t.Logf("%-14s raw=%6.1f B/doc  vjc=%8d B (%6.1f B/doc, %.2fx raw)",
				tc.name, float64(rawBytes)/float64(n), info.Size(), float64(info.Size())/float64(n), float64(info.Size())/float64(rawBytes))
		})
	}
}
