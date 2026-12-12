package durable

import (
	"bytes"
	"fmt"
	"math/bits"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
	vibejson "github.com/thesyncim/vibejson"
)

func makeUniqueDoc(i, rev int) []byte {
	var buf [384]byte
	x := uint64(i)*0x9e3779b97f4a7c15 ^ uint64(rev+1)*0xbf58476d1ce4e5b9 ^ 0x94d049bb133111eb
	const hex = "0123456789abcdef"
	for j := 0; j < len(buf); j++ {
		x ^= x >> 12
		x ^= x << 25
		x ^= x >> 27
		buf[j] = hex[(x*0x2545f4914f6cdd1d)>>60]
	}
	status := "active"
	if i%2 == 1 {
		status = "archived"
	}
	return []byte(fmt.Sprintf(`{"id":%d,"payload":"%s","rev":%d,"status":"%s"}`, i, buf[:], rev, status))
}

func statFileSize(t *testing.T, f *os.File) int64 {
	t.Helper()
	info, err := f.Stat()
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	return info.Size()
}

func verifyAndReopen(t *testing.T, path string, opts Options, wantDocs map[string][]byte) {
	t.Helper()
	vf, err := os.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		t.Fatalf("open for verify: %v", err)
	}
	report, err := Verify(vf)
	_ = vf.Close()
	if err != nil {
		t.Fatalf("Verify io error: %v", err)
	}
	if !report.OK() {
		t.Fatalf("Verify findings: %+v", report.Findings)
	}

	rf, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("reopen file: %v", err)
	}
	defer rf.Close()
	c, err := Open(rf, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer c.Close()

	snap, err := c.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer snap.Close()

	got := 0
	if err := snap.RangeRaw(func(key, value []byte) error {
		got++
		want, ok := wantDocs[string(key)]
		if !ok {
			return fmt.Errorf("unexpected key %q", key)
		}
		if !bytes.Equal(value, want) {
			return fmt.Errorf("value mismatch for key %q: got len=%d want len=%d", key, len(value), len(want))
		}
		return nil
	}); err != nil {
		t.Fatalf("RangeRaw: %v", err)
	}
	if got != len(wantDocs) {
		t.Fatalf("reopen doc count = %d, want %d", got, len(wantDocs))
	}
}

func TestInlineSpaceReclaimOverwriteChurn(t *testing.T) {
	modes := []struct {
		name string
		dur  DurabilityMode
	}{
		{"Buffered", DurabilityBufferedVisible},
		{"Sync", DurabilitySync},
	}
	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "overwrite.vjc")
			f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
			if err != nil {
				t.Fatal(err)
			}
			opts := Options{
				Durability:    mode.dur,
				Backend:       BackendPortable,
				ResidentBytes: 32 << 20,
			}
			c, err := Create(f, opts)
			if err != nil {
				_ = f.Close()
				t.Fatal(err)
			}

			const nKeys = 1500
			const batchSize = 50
			const rounds = 15
			wantDocs := make(map[string][]byte, nKeys)

			writeRound := func(rev int) {
				for start := 0; start < nKeys; start += batchSize {
					if err := c.Update(func(b *WriteBatch) error {
						for i := start; i < start+batchSize; i++ {
							k := fmt.Sprintf("key-%06d", i)
							doc := makeUniqueDoc(i, rev)
							if err := b.Put([]byte(k), doc); err != nil {
								return err
							}
							if rev == rounds {
								wantDocs[k] = doc
							}
						}
						return nil
					}); err != nil {
						t.Fatalf("round %d start %d: %v", rev, start, err)
					}
				}
				if err := c.Flush(); err != nil {
					t.Fatalf("flush round %d: %v", rev, err)
				}
			}

			writeRound(0)
			initialSize := statFileSize(t, f)
			writeRound(1)
			round1Size := statFileSize(t, f)
			for rev := 2; rev <= rounds; rev++ {
				writeRound(rev)
			}
			finalSize := statFileSize(t, f)
			ratio := float64(finalSize) / float64(max(initialSize, 1))
			plateauRatio := float64(finalSize) / float64(max(round1Size, 1))
			t.Logf("[%s] OverwriteChurn %dx: initial=%d round1=%d final=%d ratio=%.2fx plateau=%.2fx",
				mode.name, rounds, initialSize, round1Size, finalSize, ratio, plateauRatio)
			if ratio > 1.60 || plateauRatio > 1.05 {
				t.Fatalf("file size did not plateau under steady-state overwrite churn: initial=%d round1=%d final=%d ratio=%.2fx plateau=%.2fx",
					initialSize, round1Size, finalSize, ratio, plateauRatio)
			}
			if err := c.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if err := f.Close(); err != nil {
				t.Fatalf("file Close: %v", err)
			}
			verifyAndReopen(t, path, opts, wantDocs)
		})
	}
}

func TestInlineSpaceReclaimInsertDeleteWaves(t *testing.T) {
	path := filepath.Join(t.TempDir(), "waves.vjc")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	opts := Options{
		Durability:    DurabilityBufferedVisible,
		Backend:       BackendPortable,
		ResidentBytes: 32 << 20,
	}
	c, err := Create(f, opts)
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}

	const waveKeys = 500
	const deleteKeys = 450
	const waves = 10
	const batchSize = 50
	wantDocs := make(map[string][]byte, waves*(waveKeys-deleteKeys))
	var afterWave1 int64

	for wave := 0; wave < waves; wave++ {
		base := wave * waveKeys
		for start := 0; start < waveKeys; start += batchSize {
			if err := c.Update(func(b *WriteBatch) error {
				for i := start; i < start+batchSize; i++ {
					k := fmt.Sprintf("w%03d-key-%06d", wave, base+i)
					doc := makeUniqueDoc(base+i, wave)
					if err := b.Put([]byte(k), doc); err != nil {
						return err
					}
					if i >= deleteKeys {
						wantDocs[k] = doc
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("wave %d insert: %v", wave, err)
			}
		}
		for start := 0; start < deleteKeys; start += batchSize {
			if err := c.Update(func(b *WriteBatch) error {
				for i := start; i < start+batchSize; i++ {
					k := fmt.Sprintf("w%03d-key-%06d", wave, base+i)
					if err := b.Delete([]byte(k)); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("wave %d delete: %v", wave, err)
			}
		}
		if err := c.Flush(); err != nil {
			t.Fatalf("wave %d flush: %v", wave, err)
		}
		if wave == 0 {
			afterWave1 = statFileSize(t, f)
		}
	}
	finalSize := statFileSize(t, f)
	t.Logf("InsertDeleteWaves: wave1=%d final(10 waves, 500 live)=%d", afterWave1, finalSize)
	// 10 waves wrote 5,000 docs total (~2.3 MB raw), only 500 live (~230 KB).
	// File must stay tightly bounded (well below 1 MB).
	if finalSize > 1<<20 {
		t.Fatalf("file size not bounded after 10 insert/delete waves: %d bytes", finalSize)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("file Close: %v", err)
	}
	verifyAndReopen(t, path, opts, wantDocs)
}

func TestInlineSpaceReclaimBulkDelete(t *testing.T) {
	t.Run("TailDelete90Pct", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "taildel.vjc")
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		opts := Options{
			Durability:    DurabilityBufferedVisible,
			Backend:       BackendPortable,
			ResidentBytes: 32 << 20,
		}
		c, err := Create(f, opts)
		if err != nil {
			_ = f.Close()
			t.Fatal(err)
		}

		const nKeys = 4000
		const keepKeys = 400
		const batchSize = 50
		wantDocs := make(map[string][]byte, keepKeys)
		for start := 0; start < nKeys; start += batchSize {
			if err := c.Update(func(b *WriteBatch) error {
				for i := start; i < start+batchSize; i++ {
					k := fmt.Sprintf("key-%06d", i)
					doc := makeUniqueDoc(i, 0)
					if err := b.Put([]byte(k), doc); err != nil {
						return err
					}
					if i < keepKeys {
						wantDocs[k] = doc
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("insert: %v", err)
			}
		}
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
		peakSize := statFileSize(t, f)

		for start := keepKeys; start < nKeys; start += batchSize {
			if err := c.Update(func(b *WriteBatch) error {
				for i := start; i < start+batchSize; i++ {
					k := fmt.Sprintf("key-%06d", i)
					if err := b.Delete([]byte(k)); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("delete: %v", err)
			}
		}
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
		afterSize := statFileSize(t, f)
		t.Logf("TailDelete90Pct: peak=%d after=%d (%.1f%% reclaimed)", peakSize, afterSize, 100*float64(peakSize-afterSize)/float64(peakSize))
		if afterSize >= peakSize/2 {
			t.Fatalf("expected >50%% shrink on 90%% tail delete: peak=%d after=%d", peakSize, afterSize)
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		verifyAndReopen(t, path, opts, wantDocs)
	})

	t.Run("PrefixDelete90Pct", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "prefixdel.vjc")
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		opts := Options{
			Durability:    DurabilityBufferedVisible,
			Backend:       BackendPortable,
			ResidentBytes: 32 << 20,
		}
		c, err := Create(f, opts)
		if err != nil {
			_ = f.Close()
			t.Fatal(err)
		}

		const nKeys = 4000
		const delKeys = 3600
		const batchSize = 50
		wantDocs := make(map[string][]byte, nKeys-delKeys)
		for start := 0; start < nKeys; start += batchSize {
			if err := c.Update(func(b *WriteBatch) error {
				for i := start; i < start+batchSize; i++ {
					k := fmt.Sprintf("key-%06d", i)
					doc := makeUniqueDoc(i, 0)
					if err := b.Put([]byte(k), doc); err != nil {
						return err
					}
					if i >= delKeys {
						wantDocs[k] = doc
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("insert: %v", err)
			}
		}
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
		peakSize := statFileSize(t, f)

		for start := 0; start < delKeys; start += batchSize {
			if err := c.Update(func(b *WriteBatch) error {
				for i := start; i < start+batchSize; i++ {
					k := fmt.Sprintf("key-%06d", i)
					if err := b.Delete([]byte(k)); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("delete: %v", err)
			}
		}
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
		afterSize := statFileSize(t, f)
		t.Logf("PrefixDelete90Pct: peak=%d after=%d (%.1f%% reclaimed)", peakSize, afterSize, 100*float64(peakSize-afterSize)/float64(peakSize))
		if afterSize >= peakSize*60/100 {
			t.Fatalf("expected >40%% shrink on 90%% prefix delete: peak=%d after=%d", peakSize, afterSize)
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		verifyAndReopen(t, path, opts, wantDocs)
	})

	t.Run("DeleteAllDocs", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "delall.vjc")
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		opts := Options{
			Durability:    DurabilityBufferedVisible,
			Backend:       BackendPortable,
			ResidentBytes: 32 << 20,
		}
		c, err := Create(f, opts)
		if err != nil {
			_ = f.Close()
			t.Fatal(err)
		}

		const nKeys = 2000
		const batchSize = 50
		for start := 0; start < nKeys; start += batchSize {
			if err := c.Update(func(b *WriteBatch) error {
				for i := start; i < start+batchSize; i++ {
					if err := b.Put([]byte(fmt.Sprintf("key-%06d", i)), makeUniqueDoc(i, 0)); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
		peakSize := statFileSize(t, f)

		for start := 0; start < nKeys; start += batchSize {
			if err := c.Update(func(b *WriteBatch) error {
				for i := start; i < start+batchSize; i++ {
					if err := b.Delete([]byte(fmt.Sprintf("key-%06d", i))); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
		afterSize := statFileSize(t, f)
		t.Logf("DeleteAllDocs: peak=%d after=%d (%.1f%% reclaimed)", peakSize, afterSize, 100*float64(peakSize-afterSize)/float64(peakSize))
		if afterSize >= peakSize/2 {
			t.Fatalf("expected >50%% shrink on 100%% delete: peak=%d after=%d", peakSize, afterSize)
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		verifyAndReopen(t, path, opts, map[string][]byte{})
	})

	t.Run("IndexedBulkDelete", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "indexed.vjc")
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		opts := Options{
			Durability:    DurabilityBufferedVisible,
			Backend:       BackendPortable,
			ResidentBytes: 32 << 20,
			Indexes: []store.IndexDefinition{
				{Name: "by_status", Paths: []string{"/status"}},
			},
		}
		c, err := Create(f, opts)
		if err != nil {
			_ = f.Close()
			t.Fatal(err)
		}

		const nKeys = 2000
		const keepKeys = 200
		const batchSize = 50
		wantDocs := make(map[string][]byte, keepKeys)
		for start := 0; start < nKeys; start += batchSize {
			if err := c.Update(func(b *WriteBatch) error {
				for i := start; i < start+batchSize; i++ {
					k := fmt.Sprintf("key-%06d", i)
					doc := makeUniqueDoc(i, 0)
					if err := b.Put([]byte(k), doc); err != nil {
						return err
					}
					if i < keepKeys {
						wantDocs[k] = doc
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
		peakSize := statFileSize(t, f)

		for start := keepKeys; start < nKeys; start += batchSize {
			if err := c.Update(func(b *WriteBatch) error {
				for i := start; i < start+batchSize; i++ {
					if err := b.Delete([]byte(fmt.Sprintf("key-%06d", i))); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
		afterSize := statFileSize(t, f)
		t.Logf("IndexedBulkDelete: peak=%d after=%d (%.1f%% reclaimed)", peakSize, afterSize, 100*float64(peakSize-afterSize)/float64(peakSize))
		if afterSize >= peakSize*75/100 {
			t.Fatalf("expected >=25%% shrink on indexed 90%% delete: peak=%d after=%d", peakSize, afterSize)
		}

		// Verify exact index query returns only surviving "active" docs (even IDs < 200 = 100 docs).
		snap, err := c.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		needle, err := vibejson.BuildIndex([]byte(`"active"`), make([]vibejson.IndexEntry, 4))
		if err != nil {
			_ = snap.Close()
			t.Fatal(err)
		}
		masks, err := snap.AppendIndexMasks(nil, "by_status", needle)
		if err != nil {
			_ = snap.Close()
			t.Fatalf("AppendIndexMasks: %v", err)
		}
		activeCount := 0
		for _, m := range masks {
			activeCount += bits.OnesCount64(m.Bits)
		}
		_ = snap.Close()
		if activeCount != keepKeys/2 {
			t.Fatalf("index active count = %d, want %d", activeCount, keepKeys/2)
		}

		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		verifyAndReopen(t, path, opts, wantDocs)
	})

	t.Run("OpaqueOverflowBulkDelete", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "opaque.vjc")
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		opts := Options{
			Durability:    DurabilityBufferedVisible,
			Backend:       BackendPortable,
			ResidentBytes: 32 << 20,
			OpaqueValues:  true,
		}
		c, err := Create(f, opts)
		if err != nil {
			_ = f.Close()
			t.Fatal(err)
		}

		const nKeys = 200
		const keepKeys = 20
		wantDocs := make(map[string][]byte, keepKeys)
		for i := 0; i < nKeys; i++ {
			k := fmt.Sprintf("blob-%06d", i)
			blob := bytes.Repeat([]byte{byte(i + 1), byte((i * 7) ^ 0x5a)}, 4096) // 8 KiB overflow value
			if _, err := c.Put([]byte(k), blob); err != nil {
				t.Fatal(err)
			}
			if i < keepKeys {
				wantDocs[k] = blob
			}
		}
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
		peakSize := statFileSize(t, f)

		for i := keepKeys; i < nKeys; i++ {
			if _, err := c.Delete([]byte(fmt.Sprintf("blob-%06d", i))); err != nil {
				t.Fatal(err)
			}
		}
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
		afterSize := statFileSize(t, f)
		t.Logf("OpaqueOverflowBulkDelete: peak=%d after=%d (%.1f%% reclaimed)", peakSize, afterSize, 100*float64(peakSize-afterSize)/float64(peakSize))
		if afterSize >= peakSize/2 {
			t.Fatalf("expected >50%% shrink on 90%% overflow blob delete: peak=%d after=%d", peakSize, afterSize)
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		verifyAndReopen(t, path, opts, wantDocs)
	})

	t.Run("OpaqueOverflowPrefixDelete90Pct", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "opaque_prefix.vjc")
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		opts := Options{
			Durability:    DurabilityBufferedVisible,
			Backend:       BackendPortable,
			ResidentBytes: 32 << 20,
			OpaqueValues:  true,
		}
		c, err := Create(f, opts)
		if err != nil {
			_ = f.Close()
			t.Fatal(err)
		}

		const nKeys = 200
		const delKeys = 180
		wantDocs := make(map[string][]byte, nKeys-delKeys)
		for i := 0; i < nKeys; i++ {
			k := fmt.Sprintf("blob-%06d", i)
			blob := bytes.Repeat([]byte{byte(i + 1), byte((i * 7) ^ 0x5a)}, 4096) // 8 KiB overflow value
			if _, err := c.Put([]byte(k), blob); err != nil {
				t.Fatal(err)
			}
			if i >= delKeys {
				wantDocs[k] = blob
			}
		}
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
		peakSize := statFileSize(t, f)

		for i := 0; i < delKeys; i++ {
			if _, err := c.Delete([]byte(fmt.Sprintf("blob-%06d", i))); err != nil {
				t.Fatal(err)
			}
		}
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
		afterSize := statFileSize(t, f)
		t.Logf("OpaqueOverflowPrefixDelete90Pct: peak=%d after=%d (%.1f%% reclaimed)",
			peakSize, afterSize, 100*float64(peakSize-afterSize)/float64(peakSize))
		if afterSize >= peakSize/2 {
			t.Fatalf("expected >50%% shrink on 90%% overflow blob prefix delete: peak=%d after=%d", peakSize, afterSize)
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		verifyAndReopen(t, path, opts, wantDocs)
	})

	t.Run("IndexedPrefixDelete90Pct", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "indexed_prefix.vjc")
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		opts := Options{
			Durability:    DurabilityBufferedVisible,
			Backend:       BackendPortable,
			ResidentBytes: 32 << 20,
			Indexes: []store.IndexDefinition{
				{Name: "by_status", Paths: []string{"/status"}},
			},
		}
		c, err := Create(f, opts)
		if err != nil {
			_ = f.Close()
			t.Fatal(err)
		}

		const nKeys = 2000
		const delKeys = 1800
		const batchSize = 50
		wantDocs := make(map[string][]byte, nKeys-delKeys)
		for start := 0; start < nKeys; start += batchSize {
			if err := c.Update(func(b *WriteBatch) error {
				for i := start; i < start+batchSize; i++ {
					k := fmt.Sprintf("key-%06d", i)
					doc := makeUniqueDoc(i, 0)
					if err := b.Put([]byte(k), doc); err != nil {
						return err
					}
					if i >= delKeys {
						wantDocs[k] = doc
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
		peakSize := statFileSize(t, f)

		for start := 0; start < delKeys; start += batchSize {
			if err := c.Update(func(b *WriteBatch) error {
				for i := start; i < start+batchSize; i++ {
					if err := b.Delete([]byte(fmt.Sprintf("key-%06d", i))); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
		afterSize := statFileSize(t, f)
		t.Logf("IndexedPrefixDelete90Pct: peak=%d after=%d (%.1f%% reclaimed)",
			peakSize, afterSize, 100*float64(peakSize-afterSize)/float64(peakSize))
		if afterSize >= peakSize*75/100 {
			t.Fatalf("expected >=25%% shrink on indexed 90%% prefix delete: peak=%d after=%d", peakSize, afterSize)
		}

		snap, err := c.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		needle, err := vibejson.BuildIndex([]byte(`"active"`), make([]vibejson.IndexEntry, 4))
		if err != nil {
			_ = snap.Close()
			t.Fatal(err)
		}
		masks, err := snap.AppendIndexMasks(nil, "by_status", needle)
		if err != nil {
			_ = snap.Close()
			t.Fatalf("AppendIndexMasks: %v", err)
		}
		activeCount := 0
		for _, m := range masks {
			activeCount += bits.OnesCount64(m.Bits)
		}
		_ = snap.Close()
		if activeCount != (nKeys-delKeys)/2 {
			t.Fatalf("index active count = %d, want %d", activeCount, (nKeys-delKeys)/2)
		}

		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		verifyAndReopen(t, path, opts, wantDocs)
	})

	t.Run("AsyncVisibleOverflowBulkDelete90Pct", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "async_overflow.vjc")
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		opts := Options{
			Durability:    DurabilityAsyncVisible,
			Backend:       BackendPortable,
			ResidentBytes: 32 << 20,
			OpaqueValues:  true,
		}
		c, err := Create(f, opts)
		if err != nil {
			_ = f.Close()
			t.Fatal(err)
		}

		const nKeys = 200
		const delKeys = 180
		wantDocs := make(map[string][]byte, nKeys-delKeys)
		for i := 0; i < nKeys; i++ {
			k := fmt.Sprintf("blob-%06d", i)
			blob := bytes.Repeat([]byte{byte(i + 1), byte((i * 11) ^ 0x3c)}, 4096) // 8 KiB
			if _, err := c.Put([]byte(k), blob); err != nil {
				t.Fatal(err)
			}
			if i >= delKeys {
				wantDocs[k] = blob
			}
		}
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
		peakSize := statFileSize(t, f)

		for i := 0; i < delKeys; i++ {
			if _, err := c.Delete([]byte(fmt.Sprintf("blob-%06d", i))); err != nil {
				t.Fatal(err)
			}
		}
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
		afterSize := statFileSize(t, f)
		t.Logf("AsyncVisibleOverflowBulkDelete90Pct: peak=%d after=%d (%.1f%% reclaimed)",
			peakSize, afterSize, 100*float64(peakSize-afterSize)/float64(peakSize))
		if afterSize >= peakSize/2 {
			t.Fatalf("expected >50%% shrink on AsyncVisible 90%% delete: peak=%d after=%d", peakSize, afterSize)
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		verifyAndReopen(t, path, opts, wantDocs)
	})

	t.Run("SyncTailDelete90Pct", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "sync_tail.vjc")
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		opts := Options{
			Durability:    DurabilitySync,
			Backend:       BackendPortable,
			ResidentBytes: 32 << 20,
		}
		c, err := Create(f, opts)
		if err != nil {
			_ = f.Close()
			t.Fatal(err)
		}

		const nKeys = 2000
		const keepKeys = 200
		const batchSize = 50
		wantDocs := make(map[string][]byte, keepKeys)
		for start := 0; start < nKeys; start += batchSize {
			if err := c.Update(func(b *WriteBatch) error {
				for i := start; i < start+batchSize; i++ {
					k := fmt.Sprintf("key-%06d", i)
					doc := makeUniqueDoc(i, 0)
					if err := b.Put([]byte(k), doc); err != nil {
						return err
					}
					if i < keepKeys {
						wantDocs[k] = doc
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
		peakSize := statFileSize(t, f)

		for start := keepKeys; start < nKeys; start += batchSize {
			if err := c.Update(func(b *WriteBatch) error {
				for i := start; i < start+batchSize; i++ {
					if err := b.Delete([]byte(fmt.Sprintf("key-%06d", i))); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
		afterSize := statFileSize(t, f)
		t.Logf("SyncTailDelete90Pct: peak=%d after=%d (%.1f%% reclaimed)",
			peakSize, afterSize, 100*float64(peakSize-afterSize)/float64(peakSize))
		if afterSize >= peakSize*60/100 {
			t.Fatalf("expected >40%% shrink on Sync 90%% delete: peak=%d after=%d", peakSize, afterSize)
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		verifyAndReopen(t, path, opts, wantDocs)
	})
}

func TestInlineSpaceReclaimOverwriteChurnNoManualFlush(t *testing.T) {
	path := filepath.Join(t.TempDir(), "churn_noflush.vjc")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	opts := Options{
		Durability:    DurabilityBufferedVisible,
		Backend:       BackendPortable,
		ResidentBytes: 32 << 20,
	}
	c, err := Create(f, opts)
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}

	const nKeys = 1000
	const batchSize = 50
	const rounds = 20
	wantDocs := make(map[string][]byte, nKeys)
	for rev := 0; rev <= rounds; rev++ {
		for start := 0; start < nKeys; start += batchSize {
			if err := c.Update(func(b *WriteBatch) error {
				for i := start; i < start+batchSize; i++ {
					k := fmt.Sprintf("key-%06d", i)
					doc := makeUniqueDoc(i, rev)
					if err := b.Put([]byte(k), doc); err != nil {
						return err
					}
					if rev == rounds {
						wantDocs[k] = doc
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
	}
	finalSize := statFileSize(t, f)
	t.Logf("OverwriteChurnNoManualFlush (20x, 1000 keys, 0 Flush): final=%d", finalSize)
	if finalSize > 2<<20 {
		t.Fatalf("file grew unbounded without manual Flush: %d bytes", finalSize)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	verifyAndReopen(t, path, opts, wantDocs)
}

func TestInlineSpaceReclaimActiveSnapshotSafety(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snap_safe.vjc")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	opts := Options{
		Durability:    DurabilityBufferedVisible,
		Backend:       BackendPortable,
		ResidentBytes: 32 << 20,
	}
	c, err := Create(f, opts)
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}

	const nKeys = 3000
	const keepKeys = 300
	const batchSize = 50
	for start := 0; start < nKeys; start += batchSize {
		if err := c.Update(func(b *WriteBatch) error {
			for i := start; i < start+batchSize; i++ {
				if err := b.Put([]byte(fmt.Sprintf("key-%06d", i)), makeUniqueDoc(i, 0)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	peakSize := statFileSize(t, f)

	// Pin a snapshot BEFORE bulk deleting 90% of documents.
	snap, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}

	var stopReader atomic.Bool
	var readerErr error
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for !stopReader.Load() {
			count := 0
			if err := snap.RangeRaw(func(_, _ []byte) error {
				count++
				return nil
			}); err != nil {
				readerErr = fmt.Errorf("snapshot scan error: %w", err)
				return
			}
			if count != nKeys {
				readerErr = fmt.Errorf("snapshot saw %d docs, want %d", count, nKeys)
				return
			}
		}
	}()

	for start := keepKeys; start < nKeys; start += batchSize {
		if err := c.Update(func(b *WriteBatch) error {
			for i := start; i < start+batchSize; i++ {
				if err := b.Delete([]byte(fmt.Sprintf("key-%06d", i))); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	sizeWhilePinned := statFileSize(t, f)
	if sizeWhilePinned < peakSize {
		t.Fatalf("file truncated while active snapshot was pinned: peak=%d pinned=%d", peakSize, sizeWhilePinned)
	}

	stopReader.Store(true)
	wg.Wait()
	if readerErr != nil {
		_ = snap.Close()
		t.Fatal(readerErr)
	}
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}

	// Now that the snapshot is released, the next Flush reclaims and truncates.
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	// Trigger one lightweight write + Flush if no dirty overlay existed.
	if _, err := c.Put([]byte("key-000000"), makeUniqueDoc(0, 1)); err != nil {
		t.Fatal(err)
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	afterReleaseSize := statFileSize(t, f)
	t.Logf("ActiveSnapshotSafety: peak=%d whilePinned=%d afterRelease=%d", peakSize, sizeWhilePinned, afterReleaseSize)
	if afterReleaseSize >= peakSize/2 {
		t.Fatalf("expected >50%% shrink after snapshot release: peak=%d afterRelease=%d", peakSize, afterReleaseSize)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	vf, err := os.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	report, err := Verify(vf)
	_ = vf.Close()
	if err != nil || !report.OK() {
		t.Fatalf("Verify after snapshot-safe reclaim: err=%v findings=%+v", err, report.Findings)
	}
}

func TestInlineSpaceReclaimFaultDeviceCrashSafety(t *testing.T) {
	opts := Options{
		Durability:    DurabilityBufferedVisible,
		Backend:       BackendPortable,
		ResidentBytes: 32 << 20,
	}

	runWorkload := func(plan storeio.FaultPlan) (crashedPath string, commits int, faulted bool) {
		fc := &faultController{plan: plan}
		prev := storeCommitterFactory
		storeCommitterFactory = fc.factory()
		defer func() { storeCommitterFactory = prev }()

		path := filepath.Join(t.TempDir(), "crash.vjc")
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		c, err := Create(f, opts)
		if err != nil {
			_ = f.Close()
			return path, 0, fc.device != nil && fc.device.Faulted()
		}

		const nKeys = 1500
		const keepKeys = 150
		const batchSize = 50
		for start := 0; start < nKeys; start += batchSize {
			if err := c.Update(func(b *WriteBatch) error {
				for i := start; i < start+batchSize; i++ {
					if err := b.Put([]byte(fmt.Sprintf("key-%06d", i)), makeUniqueDoc(i, 0)); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				break
			}
		}
		_ = c.Flush()
		if fc.device.Faulted() {
			_ = c.Close()
			_ = f.Close()
			return path, fc.device.Commits(), true
		}

		for start := keepKeys; start < nKeys; start += batchSize {
			if err := c.Update(func(b *WriteBatch) error {
				for i := start; i < start+batchSize; i++ {
					if err := b.Delete([]byte(fmt.Sprintf("key-%06d", i))); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				break
			}
		}
		_ = c.Flush()
		commits = fc.device.Commits()
		faulted = fc.device.Faulted()
		_ = c.Close()
		_ = f.Close()
		return path, commits, faulted
	}

	// Probe pass: discover total commit ordinals (bulk delete + empty leaf
	// reclaim + tail leaf relocation + tail trim + dual-root truncate).
	_, totalCommits, _ := runWorkload(storeio.FaultPlan{})
	if totalCommits < 4 {
		t.Fatalf("expected >=4 device commits in bulk-delete reclaim workload, got %d", totalCommits)
	}

	phases := []storeio.FaultPhase{
		storeio.FaultAfterDataWrite,
		storeio.FaultAfterBarrier,
		storeio.FaultTornRoot,
		storeio.FaultAfterRootWrite,
		storeio.FaultAfterFinalSync,
	}

	// Inject crashes across the last 10 commits (covering the delete fold,
	// empty-leaf removals, tail relocation, tail trim, and dual-root advance).
	startOrdinal := max(1, totalCommits-10)
	checked := 0
	for ordinal := startOrdinal; ordinal < totalCommits; ordinal++ {
		for _, phase := range phases {
			plan := storeio.FaultPlan{
				Commit: ordinal,
				Phase:  phase,
			}
			crashedPath, _, faulted := runWorkload(plan)
			if !faulted {
				continue
			}
			checked++
			// Verify crashed image offline.
			vf, err := os.OpenFile(crashedPath, os.O_RDONLY, 0)
			if err != nil {
				t.Fatalf("ordinal=%d phase=%v open verify: %v", ordinal, phase, err)
			}
			report, err := Verify(vf)
			_ = vf.Close()
			if err != nil || !report.OK() {
				t.Fatalf("ordinal=%d phase=%v Verify failed: err=%v findings=%+v", ordinal, phase, err, report.Findings)
			}
			// Reopen with durable.Open and scan all docs.
			rf, err := os.OpenFile(crashedPath, os.O_RDWR, 0)
			if err != nil {
				t.Fatalf("ordinal=%d phase=%v reopen: %v", ordinal, phase, err)
			}
			reopened, err := Open(rf, opts)
			if err != nil {
				_ = rf.Close()
				t.Fatalf("ordinal=%d phase=%v Open failed: %v", ordinal, phase, err)
			}
			snap, err := reopened.Snapshot()
			if err != nil {
				_ = reopened.Close()
				_ = rf.Close()
				t.Fatalf("ordinal=%d phase=%v Snapshot failed: %v", ordinal, phase, err)
			}
			if err := snap.RangeRaw(func(_, _ []byte) error { return nil }); err != nil {
				_ = snap.Close()
				_ = reopened.Close()
				_ = rf.Close()
				t.Fatalf("ordinal=%d phase=%v RangeRaw failed: %v", ordinal, phase, err)
			}
			_ = snap.Close()
			if err := reopened.Close(); err != nil {
				_ = rf.Close()
				t.Fatalf("ordinal=%d phase=%v Close failed: %v", ordinal, phase, err)
			}
			_ = rf.Close()
		}
	}
	t.Logf("FaultDeviceCrashSafety: verified %d crash points across ordinals %d..%d (total=%d)", checked, startOrdinal, totalCommits, totalCommits)
	if checked == 0 {
		t.Fatal("no crash points were exercised")
	}
}

func TestInlineSpaceReclaimOverflowPrefixFaultDeviceCrashSafety(t *testing.T) {
	opts := Options{
		Durability:    DurabilityBufferedVisible,
		Backend:       BackendPortable,
		ResidentBytes: 32 << 20,
		OpaqueValues:  true,
	}

	runWorkload := func(plan storeio.FaultPlan) (crashedPath string, commits int, faulted bool) {
		fc := &faultController{plan: plan}
		prev := storeCommitterFactory
		storeCommitterFactory = fc.factory()
		defer func() { storeCommitterFactory = prev }()

		path := filepath.Join(t.TempDir(), "overflow_crash.vjc")
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		c, err := Create(f, opts)
		if err != nil {
			_ = f.Close()
			return path, 0, fc.device != nil && fc.device.Faulted()
		}

		const nKeys = 80
		const delKeys = 70
		for i := 0; i < nKeys; i++ {
			// Deterministic incompressible 8 KiB blob so each overflow value occupies
			// multi-quantum extents and drives multi-commit tail relocation under LZ4.
			blob := make([]byte, 8192)
			x := uint64(i+1)*0x9e3779b97f4a7c15 ^ 0x5a5a5a5a5a5a5a5a
			for j := 0; j < len(blob); j += 8 {
				x ^= x >> 12
				x ^= x << 25
				x ^= x >> 27
				v := x * 0x2545f4914f6cdd1d
				blob[j] = byte(v)
				blob[j+1] = byte(v >> 8)
				blob[j+2] = byte(v >> 16)
				blob[j+3] = byte(v >> 24)
				blob[j+4] = byte(v >> 32)
				blob[j+5] = byte(v >> 40)
				blob[j+6] = byte(v >> 48)
				blob[j+7] = byte(v >> 56)
			}
			if _, err := c.Put([]byte(fmt.Sprintf("blob-%06d", i)), blob); err != nil {
				break
			}
		}
		_ = c.Flush()
		if fc.device.Faulted() {
			_ = c.Close()
			_ = f.Close()
			return path, fc.device.Commits(), true
		}

		for i := 0; i < delKeys; i++ {
			if _, err := c.Delete([]byte(fmt.Sprintf("blob-%06d", i))); err != nil {
				break
			}
		}
		_ = c.Flush()
		commits = fc.device.Commits()
		faulted = fc.device.Faulted()
		_ = c.Close()
		_ = f.Close()
		return path, commits, faulted
	}

	_, totalCommits, _ := runWorkload(storeio.FaultPlan{})
	if totalCommits < 6 {
		t.Fatalf("expected >=6 device commits in overflow prefix-delete workload, got %d", totalCommits)
	}

	phases := []storeio.FaultPhase{
		storeio.FaultAfterDataWrite,
		storeio.FaultAfterBarrier,
		storeio.FaultTornRoot,
		storeio.FaultAfterRootWrite,
		storeio.FaultAfterFinalSync,
	}

	// Cover the final 8 commits: overflow relocation, free-log low-end fold,
	// tail trim, and dual-root advance before ftruncate.
	startOrdinal := max(1, totalCommits-8)
	checked := 0
	for ordinal := startOrdinal; ordinal < totalCommits; ordinal++ {
		for _, phase := range phases {
			crashedPath, _, faulted := runWorkload(storeio.FaultPlan{
				Commit: ordinal,
				Phase:  phase,
			})
			if !faulted {
				continue
			}
			checked++
			vf, err := os.OpenFile(crashedPath, os.O_RDONLY, 0)
			if err != nil {
				t.Fatalf("ordinal=%d phase=%v open verify: %v", ordinal, phase, err)
			}
			report, err := Verify(vf)
			_ = vf.Close()
			if err != nil || !report.OK() {
				t.Fatalf("ordinal=%d phase=%v Verify failed: err=%v findings=%+v", ordinal, phase, err, report.Findings)
			}
			rf, err := os.OpenFile(crashedPath, os.O_RDWR, 0)
			if err != nil {
				t.Fatalf("ordinal=%d phase=%v reopen: %v", ordinal, phase, err)
			}
			reopened, err := Open(rf, opts)
			if err != nil {
				_ = rf.Close()
				t.Fatalf("ordinal=%d phase=%v Open failed: %v", ordinal, phase, err)
			}
			snap, err := reopened.Snapshot()
			if err != nil {
				_ = reopened.Close()
				_ = rf.Close()
				t.Fatalf("ordinal=%d phase=%v Snapshot failed: %v", ordinal, phase, err)
			}
			if err := snap.RangeRaw(func(_, _ []byte) error { return nil }); err != nil {
				_ = snap.Close()
				_ = reopened.Close()
				_ = rf.Close()
				t.Fatalf("ordinal=%d phase=%v RangeRaw failed: %v", ordinal, phase, err)
			}
			_ = snap.Close()
			if err := reopened.Close(); err != nil {
				_ = rf.Close()
				t.Fatalf("ordinal=%d phase=%v Close failed: %v", ordinal, phase, err)
			}
			_ = rf.Close()
		}
	}
	t.Logf("OverflowPrefixFaultDeviceCrashSafety: verified %d crash points across ordinals %d..%d (total=%d)", checked, startOrdinal, totalCommits, totalCommits)
	if checked == 0 {
		t.Fatal("no overflow crash points were exercised")
	}
}

// TestInlineSpaceReclaimTailTrimToEmptyPreservesFreeSetMirror verifies that
// when TrimTailFreeExtent trims the last reusable extent during a metadata-only
// root advance (leaving liveCount == 0, retireScratch == 0, and
// reclaimer.PendingCount() == 0) while on-disk free-log pages still exist,
// foldFreeLog records those retired free-log pages on disk rather than
// publishing an empty free log that disagrees with in-memory reclaimer state.
func TestInlineSpaceReclaimTailTrimToEmptyPreservesFreeSetMirror(t *testing.T) {
	path := filepath.Join(t.TempDir(), "trim-to-empty.vjc")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	opts := testFileStoreOptions()
	opts.Durability = DurabilityAsyncVisible
	opts.ResidentBytes = 8 << 20
	opts.BufferCount = 1024
	opts.MaxRetiredExtents = 1024
	c, err := Create(f, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	// Grow the file past tailReclaimMinFileBytes (512 KiB) so tail reclaim
	// activates and produces on-disk free-log segments/index/delta pages.
	for i := range 20 {
		if _, err := c.Put([]byte(fmt.Sprintf("k-%02d", i)), makeUniqueDoc(i, 0)); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	// Spill past InlineFreeDeltaCapacity so on-disk free-log pages exist before
	// forcing a fold (otherwise foldFreeLog keeps small sets inline). Deleting
	// every other external (>InlineValueBytes) doc creates >InlineFreeDeltaCapacity
	// non-contiguous free extents that cannot coalesce.
	const spillDocs = 2 * (storeio.InlineFreeDeltaCapacity + 16)
	spillPad := bytes.Repeat([]byte("s"), opts.InlineValueBytes+64)
	for i := range spillDocs {
		doc := fmt.Appendf(nil, `{"spill":%d,"pad":%q}`, i, spillPad)
		if _, err := c.Put([]byte(fmt.Sprintf("spill-%03d", i)), doc); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < spillDocs; i += 2 {
		if _, err := c.Delete([]byte(fmt.Sprintf("spill-%03d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	// Force a fold so free-log pages exist on disk.
	c.writer.Lock()
	c.freeFoldRequired = true
	c.writer.Unlock()
	if _, err := c.Put([]byte("k-00"), makeUniqueDoc(0, 1)); err != nil {
		t.Fatal(err)
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	// Arrange a deterministic state with:
	// - non-empty on-disk free-log pages (c.freeSegments / c.freeIndexPages / c.freeDeltaPages)
	// - reclaimer.PendingCount() == 0
	// - exactly one reusable extent sitting at the file tail (>= 64 KiB) above all live pages
	// Then call advanceFreeReclaimRootLocked() directly so TrimTailFreeExtent
	// trims that sole reusable extent (liveCount == 0).
	c.writer.Lock()
	st := c.state.Load()
	if err := c.refreshReusable(st); err != nil {
		c.writer.Unlock()
		t.Fatal(err)
	}
	// Drain any pending retirements by advancing twice if needed.
	for range 3 {
		if c.reclaimer.PendingCount() == 0 {
			break
		}
		// Force a small no-op fold/advance only if pending > 0.
		c.writer.Unlock()
		if _, err := c.Put([]byte("k-01"), makeUniqueDoc(1, 2)); err != nil {
			t.Fatal(err)
		}
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
		c.writer.Lock()
		st = c.state.Load()
		if err := c.refreshReusable(st); err != nil {
			c.writer.Unlock()
			t.Fatal(err)
		}
	}
	// Ensure we have on-disk free-log pages and a single tail extent >= 64 KiB
	// with fileEnd >= tailReclaimMinFileBytes.
	if len(c.freeSegments) == 0 && len(c.freeIndexPages) == 0 && len(c.freeDeltaPages) == 0 {
		c.writer.Unlock()
		t.Fatal("expected on-disk free-log pages before tail trim")
	}
	// Clear pending retirements and replace reusable with a single synthetic
	// tail extent above all live pages by extending state.fileEnd cleanly.
	tailLen := uint64(tailReclaimMinBytes)
	baseEnd := max(st.fileEnd, uint64(tailReclaimMinFileBytes))
	newFileEnd := baseEnd + tailLen
	_, _ = c.reclaimer.AppendReusable(make([]storeio.FreeExtent, 0, 1024), st.root.Generation+100, st.root.Generation+100, 1024)
	c.reusable = append(c.reusable[:0], storeio.FreeExtent{
		Offset:            baseEnd,
		Length:            tailLen,
		RetiredGeneration: 1,
	})
	if err := c.rebuildReusableIndex(); err != nil {
		c.writer.Unlock()
		t.Fatal(err)
	}
	if err := f.Truncate(int64(newFileEnd)); err != nil {
		c.writer.Unlock()
		t.Fatal(err)
	}
	nextState := *st
	nextState.fileEnd = newFileEnd
	c.state.Store(&nextState)
	t.Logf("before trim: gen=%d fileEnd=%d segs=%d idx=%d delta=%d reusable=%+v pending=%d",
		nextState.root.Generation, nextState.fileEnd,
		len(c.freeSegments), len(c.freeIndexPages), len(c.freeDeltaPages),
		c.reusable, c.reclaimer.PendingCount())
	if err := c.advanceFreeReclaimRootLocked(); err != nil {
		c.writer.Unlock()
		t.Fatalf("advanceFreeReclaimRootLocked: %v", err)
	}
	afterSt := c.state.Load()
	t.Logf("after trim: gen=%d fileEnd=%d segs=%d idx=%d delta=%d reusable=%+v pending=%d",
		afterSt.root.Generation, afterSt.fileEnd,
		len(c.freeSegments), len(c.freeIndexPages), len(c.freeDeltaPages),
		c.reusable, c.reclaimer.PendingCount())
	c.writer.Unlock()

	assertFreeSetMirror(t, c, "after tail trim to empty")
}

// deterministicIncompressibleBytes fills an n-byte slice with deterministic
// high-entropy xorshift64* bytes that do not compress under LZ4 overflow page
// compression.
func deterministicIncompressibleBytes(seed uint64, n int) []byte {
	out := make([]byte, n)
	x := seed*0x9e3779b97f4a7c15 ^ 0x5a5a5a5a5a5a5a5a
	if x == 0 {
		x = 0x2545f4914f6cdd1d
	}
	i := 0
	for ; i+8 <= n; i += 8 {
		x ^= x >> 12
		x ^= x << 25
		x ^= x >> 27
		v := x * 0x2545f4914f6cdd1d
		out[i] = byte(v)
		out[i+1] = byte(v >> 8)
		out[i+2] = byte(v >> 16)
		out[i+3] = byte(v >> 24)
		out[i+4] = byte(v >> 32)
		out[i+5] = byte(v >> 40)
		out[i+6] = byte(v >> 48)
		out[i+7] = byte(v >> 56)
	}
	if i < n {
		x ^= x >> 12
		x ^= x << 25
		x ^= x >> 27
		v := x * 0x2545f4914f6cdd1d
		for ; i < n; i++ {
			out[i] = byte(v)
			v >>= 8
		}
	}
	return out
}

// deterministicIncompressibleASCII fills an n-byte slice with deterministic
// 64-symbol JSON-safe ASCII characters that do not shrink by a quantum under
// LZ4 overflow page compression.
func deterministicIncompressibleASCII(seed uint64, n int) []byte {
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	out := make([]byte, n)
	x := seed*0x9e3779b97f4a7c15 ^ 0x5a5a5a5a5a5a5a5a
	if x == 0 {
		x = 0x2545f4914f6cdd1d
	}
	for i := 0; i < n; {
		x ^= x >> 12
		x ^= x << 25
		x ^= x >> 27
		v := x * 0x2545f4914f6cdd1d
		for shift := 0; shift < 60 && i < n; shift += 6 {
			out[i] = alphabet[(v>>shift)&63]
			i++
		}
	}
	return out
}

// TestInlineSpaceReclaimSingleCommitTailTrimCrashSafety tears a single commit
// that actually lowers FileEnd via TrimTailFreeExtent + AllocateLow +
// foldFreeLog on a >512 KiB store at every changed page and root write cut,
// verifying every torn image recovers cleanly and every advertised free byte
// is provably dead.
func TestInlineSpaceReclaimSingleCommitTailTrimCrashSafety(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tail-trim-crash.vjc")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	opts := testFileStoreOptions()
	opts.Durability = DurabilityAsyncVisible
	opts.ResidentBytes = 8 << 20
	opts.BufferCount = 1024
	opts.MaxRetiredExtents = 1024
	c, recorder := createRecordedStore(t, f, opts)
	defer c.Close()

	// Insert enough keys with 8 KiB payloads to exceed 512 KiB, then delete
	// the high-offset tail keys so a large trailing free extent forms.
	const nKeys = 40
	const keepKeys = 10
	for i := range nKeys {
		key := fmt.Sprintf("key-%02d", i)
		doc := []byte(fmt.Sprintf(`{"id":%d,"pad":%q}`, i, deterministicIncompressibleASCII(uint64(i+1)^0x12345678, 16<<10)))
		if _, err := c.Put([]byte(key), doc); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	// Delete the tail keys without calling Flush (which would run multi-commit
	// reclaimTrailingSpaceLocked); instead wait for the delete commits to be
	// physically durable and advance once so the deleted tail extents enter
	// c.reusable, then tear ONE single advanceFreeReclaimRootLocked commit that
	// trims the tail.
	for i := keepKeys; i < nKeys; i++ {
		key := fmt.Sprintf("key-%02d", i)
		if _, err := c.Delete([]byte(key)); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.waitPublished(c.Generation()); err != nil {
		t.Fatal(err)
	}

	c.writer.Lock()
	// Lift pending tail retirements and relocate any high-offset tail leaf
	// down into low holes so a >=64 KiB trailing reusable extent forms, then
	// capture and tear ONE single advanceFreeReclaimRootLocked commit that
	// trims the tail.
	for range 6 {
		st := c.state.Load()
		if err := c.refreshReusable(st); err != nil {
			c.writer.Unlock()
			t.Fatal(err)
		}
		if c.trailingReusableBytesLocked(st.fileEnd) >= tailReclaimMinBytes &&
			!c.hasHighFreeLogPagesLocked(st.fileEnd) {
			break
		}
		c.relocateTailLeavesLocked()
		st = c.state.Load()
		if err := c.refreshReusable(st); err != nil {
			c.writer.Unlock()
			t.Fatal(err)
		}
		if c.trailingReusableBytesLocked(st.fileEnd) >= tailReclaimMinBytes &&
			!c.hasHighFreeLogPagesLocked(st.fileEnd) {
			break
		}
		if err := c.advanceFreeReclaimRootLocked(); err != nil {
			c.writer.Unlock()
			t.Fatal(err)
		}
	}
	beforeFileEnd := c.state.Load().fileEnd
	commits := recorder.capture(t, c, func() {
		defer c.writer.Unlock()
		if err := c.advanceFreeReclaimRootLocked(); err != nil {
			t.Fatalf("tail-trim commit: %v", err)
		}
	})
	afterFileEnd := c.state.Load().fileEnd
	if len(commits) != 1 {
		t.Fatalf("tail-trim advance issued %d device commits, want 1", len(commits))
	}
	if afterFileEnd >= beforeFileEnd {
		t.Fatalf("expected TrimTailFreeExtent to lower fileEnd: before=%d after=%d", beforeFileEnd, afterFileEnd)
	}
	torn := tearDeviceCommits(t, opts, commits,
		fmt.Sprintf("tail-trim(%d->%d)", beforeFileEnd, afterFileEnd))
	t.Logf("tore %d images for single tail-trim commit (fileEnd %d -> %d)", torn, beforeFileEnd, afterFileEnd)
}

func BenchmarkInlineSpaceReclaimOverwriteCommit(b *testing.B) {
	path := filepath.Join(b.TempDir(), "bench.vjc")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	c, err := Create(f, Options{
		Durability:    DurabilityBufferedVisible,
		Backend:       BackendPortable,
		ResidentBytes: 32 << 20,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()

	const nKeys = 1000
	keys := make([][]byte, nKeys)
	for i := range nKeys {
		keys[i] = []byte(fmt.Sprintf("key-%06d", i))
	}
	for start := 0; start < nKeys; start += 50 {
		if err := c.Update(func(wb *WriteBatch) error {
			for i := start; i < start+50; i++ {
				if err := wb.Put(keys[i], makeUniqueDoc(i, 0)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			b.Fatal(err)
		}
	}
	if err := c.Flush(); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		idx := (i * 50) % nKeys
		rev := i + 1
		if err := c.Update(func(wb *WriteBatch) error {
			for j := 0; j < 50; j++ {
				k := (idx + j) % nKeys
				if err := wb.Put(keys[k], makeUniqueDoc(k, rev)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			b.Fatal(err)
		}
		if (i+1)%20 == 0 {
			if err := c.Flush(); err != nil {
				b.Fatal(err)
			}
		}
	}
}
