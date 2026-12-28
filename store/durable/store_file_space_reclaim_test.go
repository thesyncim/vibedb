package durable

import (
	"bytes"
	"fmt"
	"math/bits"
	"os"
	"path/filepath"
	"testing"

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
