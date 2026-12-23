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

func alpVJCBenchCorpora(n int) []struct {
	name string
	doc  func(int) []byte
} {
	prices := make([][]byte, n)
	{
		rng := rand.New(rand.NewSource(11))
		for i := range n {
			cents := int64(50 + rng.Intn(99950))
			prices[i] = fmt.Appendf(nil, "%d.%02d", cents/100, cents%100)
		}
	}
	geoLat := make([][]byte, n)
	{
		rng := rand.New(rand.NewSource(22))
		for i := range n {
			micro := int64(37_700_000 + rng.Intn(120_000))
			geoLat[i] = fmt.Appendf(nil, "%d.%06d", micro/1_000_000, micro%1_000_000)
		}
	}
	cpuPct := make([][]byte, n)
	{
		rng := rand.New(rand.NewSource(33))
		for i := range n {
			tenths := int64(rng.Intn(1001))
			cpuPct[i] = fmt.Appendf(nil, "%d.%d", tenths/10, tenths%10)
		}
	}
	sensor := make([][]byte, n)
	{
		rng := rand.New(rand.NewSource(44))
		milli := int64(21_500)
		for i := range n {
			milli += int64(rng.Intn(11) - 4)
			sensor[i] = fmt.Appendf(nil, "%d.%03d", milli/1000, milli%1000)
		}
	}
	mixed := make([][]byte, n)
	{
		rng := rand.New(rand.NewSource(55))
		specials := []string{"1.5e-4", "19.990", "-0.00", "2.5E+3", "0.0001"}
		for i := range n {
			if i%20 == 7 {
				mixed[i] = []byte(specials[(i/20)%len(specials)])
				continue
			}
			cents := int64(-5000 + rng.Intn(50000))
			if cents == 0 {
				cents = 1
			}
			if cents < 0 {
				v := -cents
				mixed[i] = fmt.Appendf(nil, "-%d.%02d", v/100, v%100)
			} else {
				mixed[i] = fmt.Appendf(nil, "%d.%02d", cents/100, cents%100)
			}
		}
	}
	return []struct {
		name string
		doc  func(int) []byte
	}{
		{"prices_2dp", func(i int) []byte {
			return fmt.Appendf(nil, `{"id":%d,"price":%s}`, i, prices[i])
		}},
		{"geo_lat_6dp", func(i int) []byte {
			return fmt.Appendf(nil, `{"id":%d,"lat":%s}`, i, geoLat[i])
		}},
		{"cpu_pct_1dp", func(i int) []byte {
			return fmt.Appendf(nil, `{"id":%d,"cpu":%s}`, i, cpuPct[i])
		}},
		{"sensor_monotonic_3dp", func(i int) []byte {
			return fmt.Appendf(nil, `{"id":%d,"temp":%s}`, i, sensor[i])
		}},
		{"mixed_sci_exceptions", func(i int) []byte {
			return fmt.Appendf(nil, `{"id":%d,"val":%s}`, i, mixed[i])
		}},
	}
}

func TestALPVJCCorpus(t *testing.T) {
	const n = 4096
	for _, tc := range alpVJCBenchCorpora(n) {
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
			snap, err := col.Snapshot()
			if err != nil {
				_ = col.Close()
				_ = f.Close()
				t.Fatal(err)
			}
			seen := 0
			if err := snap.RangeRaw(func(k, v []byte) error {
				want, wErr := vibejson.AppendCanonicalize(nil, tc.doc(seen))
				if wErr != nil {
					return wErr
				}
				if !bytes.Equal(v, want) {
					return fmt.Errorf("row %d mismatch: got=%s want=%s", seen, v, want)
				}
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
			for _, idx := range []int{0, 7, 27, n / 2, n - 1} {
				var ptBuf []byte
				ptKey := fmt.Appendf(nil, "k%08d", idx)
				ptVal, ok, err := snap.AppendRaw(ptBuf[:0], ptKey)
				wantPt, wErr := vibejson.AppendCanonicalize(nil, tc.doc(idx))
				if err != nil || wErr != nil || !ok || !bytes.Equal(ptVal, wantPt) {
					_ = snap.Close()
					_ = col.Close()
					_ = f.Close()
					t.Fatalf("point read row %d mismatch: ok=%v err=%v got=%s want=%s", idx, ok, err, ptVal, wantPt)
				}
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
			t.Logf("%-22s raw=%6.1f B/doc  vjc=%8d B (%6.1f B/doc, %.2fx raw)",
				tc.name, float64(rawBytes)/float64(n), info.Size(), float64(info.Size())/float64(n), float64(info.Size())/float64(rawBytes))
		})
	}
}
