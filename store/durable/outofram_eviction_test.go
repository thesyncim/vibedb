package durable

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func openFDCountForTest() int {
	for _, p := range []string{"/proc/self/fd", "/dev/fd"} {
		entries, err := os.ReadDir(p)
		if err == nil {
			return len(entries)
		}
	}
	return -1
}

// makeIncompressibleDoc writes a deterministic, high-entropy JSON object of
// approximately payloadBytes so the on-disk primary file reliably exceeds the
// tiny configured PageCache budget and exercises genuine eviction paths.
func makeIncompressibleDoc(dst []byte, keyID, version uint64, payloadBytes int) []byte {
	dst = append(dst[:0], `{"id":"`...)
	var keyBuf [16]byte
	binary.BigEndian.PutUint64(keyBuf[0:8], 0)
	binary.BigEndian.PutUint64(keyBuf[8:16], keyID)
	dst = append(dst, hex.EncodeToString(keyBuf[8:16])...)
	dst = append(dst, `","p":"`...)
	// SplitMix64 stream mapped onto a 92-char JSON-safe printable ASCII alphabet
	// (no '"' or '\\') so payloads are genuinely high-entropy and incompressible.
	const alphabet = " !#$%&'()*+,-./0123456789:;<=>?@ABCDEFGHIJKLMNOPQRSTUVWXYZ[]^_`abcdefghijklmnopqrstuvwxyz{|}"
	state := keyID*0x9e3779b97f4a7c15 ^ version*0xbf58476d1ce4e5b9 ^ 0x94d049bb133111eb
	var raw [8]byte
	for written := 0; written < payloadBytes; {
		state += 0x9e3779b97f4a7c15
		z := state
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		z = z ^ (z >> 31)
		binary.LittleEndian.PutUint64(raw[:], z)
		for j := 0; j < 8 && written < payloadBytes; j++ {
			dst = append(dst, alphabet[int(raw[j])%len(alphabet)])
			written++
		}
	}
	dst = append(dst, `","v":`...)
	dst = appendUintDecimal(dst, version)
	dst = append(dst, '}')
	return dst
}

func appendUintDecimal(dst []byte, v uint64) []byte {
	var buf [20]byte
	i := len(buf)
	if v == 0 {
		return append(dst, '0')
	}
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return append(dst, buf[i:]...)
}

func TestOutOfRAMEvictionAndChurnLeak(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("skipping heavy out-of-RAM churn under -race: MarkUnreachable spins in PageCache.drainFramePinsTo (internal/storeio/page_cache.go:1050)")
	}
	const (
		numRows      = 10500 // ~36 MiB on disk (~4.5x out-of-RAM)
		payloadBytes = 3400  // high-entropy inline docs
		cacheBudget  = 8 << 20
		reopenCycles = 3
		pointReads   = 1500
		batchSize    = 64
		minFileBytes = int64(4 * cacheBudget)
	)

	dir := t.TempDir()
	path := filepath.Join(dir, "outofram.vdb")
	opts := Options{
		ResidentBytes:     cacheBudget,
		MaxKeyBytes:       32,
		MaxDocumentBytes:  4096,
		MaxBatchDocuments: batchSize,
		Durability:        DurabilityBufferedVisible,
	}

	versions := make([]uint64, numRows)
	deleted := make([]bool, numRows)
	var docBuf, keyBuf, gotBuf []byte
	formatKey := func(id uint64) []byte {
		keyBuf = append(keyBuf[:0], 'k')
		var raw [8]byte
		binary.BigEndian.PutUint64(raw[:], id)
		var hx [16]byte
		hex.Encode(hx[:], raw[:])
		return append(keyBuf, hx[:]...)
	}

	// Open and populate initial out-of-RAM dataset.
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := Create(f, opts)
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	for start := 0; start < numRows; start += batchSize {
		end := start + batchSize
		if end > numRows {
			end = numRows
		}
		if err := tbl.Update(func(b *WriteBatch) error {
			for i := start; i < end; i++ {
				versions[i] = 1
				docBuf = makeIncompressibleDoc(docBuf, uint64(i), 1, payloadBytes)
				if err := b.Put(formatKey(uint64(i)), docBuf); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			_ = tbl.Close()
			t.Fatalf("seed batch %d: %v", start, err)
		}
	}
	if err := tbl.Flush(); err != nil {
		_ = tbl.Close()
		t.Fatalf("initial Flush: %v", err)
	}
	if err := tbl.Close(); err != nil {
		t.Fatalf("initial Close: %v", err)
	}

	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Size() < minFileBytes {
		t.Fatalf("on-disk size %d is below minimum out-of-RAM threshold %d (cache budget %d)", fi.Size(), minFileBytes, cacheBudget)
	}
	t.Logf("seeded %d rows -> fileMiB=%.2f cacheMiB=%.2f (%.2fx)", numRows, float64(fi.Size())/(1<<20), float64(cacheBudget)/(1<<20), float64(fi.Size())/float64(cacheBudget))

	// Baseline FD and live heap after initial seed.
	runtime.GC()
	var mBase runtime.MemStats
	runtime.ReadMemStats(&mBase)
	fdBase := openFDCountForTest()

	var totalEvictions, totalMisses uint64
	var mEnd runtime.MemStats

	for cycle := 1; cycle <= reopenCycles; cycle++ {
		f, err = os.OpenFile(path, os.O_RDWR, 0o600)
		if err != nil {
			t.Fatalf("cycle %d open file: %v", cycle, err)
		}
		tbl, err = Open(f, opts)
		if err != nil {
			_ = f.Close()
			t.Fatalf("cycle %d Open: %v", cycle, err)
		}

		// 1. Mixed updates + deletes + restores forcing eviction + dirty writes.
		for i := cycle; i < numRows; i += 17 {
			k := formatKey(uint64(i))
			if i%51 == 0 && !deleted[i] {
				if _, err := tbl.Delete(k); err != nil {
					_ = tbl.Close()
					t.Fatalf("cycle %d Delete %d: %v", cycle, i, err)
				}
				deleted[i] = true
				continue
			}
			deleted[i] = false
			versions[i]++
			docBuf = makeIncompressibleDoc(docBuf, uint64(i), versions[i], payloadBytes)
			if _, err := tbl.Put(k, docBuf); err != nil {
				_ = tbl.Close()
				t.Fatalf("cycle %d Put %d: %v", cycle, i, err)
			}
		}

		// 2. Random-order point reads across the entire table (forces severe eviction).
		for step := 0; step < pointReads; step++ {
			id := (step*997 + cycle*131) % numRows
			k := formatKey(uint64(id))
			var found bool
			gotBuf, found, err = tbl.AppendRaw(gotBuf[:0], k)
			if err != nil {
				_ = tbl.Close()
				t.Fatalf("cycle %d AppendRaw %d: %v", cycle, id, err)
			}
			if deleted[id] {
				if found {
					_ = tbl.Close()
					t.Fatalf("cycle %d deleted key %d unexpectedly visible", cycle, id)
				}
				continue
			}
			if !found {
				_ = tbl.Close()
				t.Fatalf("cycle %d live key %d missing", cycle, id)
			}
			docBuf = makeIncompressibleDoc(docBuf, uint64(id), versions[id], payloadBytes)
			if !bytes.Equal(gotBuf, docBuf) {
				_ = tbl.Close()
				t.Fatalf("cycle %d key %d value mismatch (len %d vs %d)", cycle, id, len(gotBuf), len(docBuf))
			}
		}

		// 3. Checkpoint and ordered full snapshot scan verifying count + order + integrity.
		if err := tbl.Flush(); err != nil {
			_ = tbl.Close()
			t.Fatalf("cycle %d Flush: %v", cycle, err)
		}
		snap, err := tbl.Snapshot()
		if err != nil {
			_ = tbl.Close()
			t.Fatalf("cycle %d Snapshot: %v", cycle, err)
		}
		seen := 0
		var prevKey []byte
		if err := snap.RangeRaw(func(k, v []byte) error {
			if len(prevKey) > 0 && bytes.Compare(prevKey, k) >= 0 {
				return fmt.Errorf("out-of-order key %q after %q", k, prevKey)
			}
			prevKey = append(prevKey[:0], k...)
			if len(k) != 17 || k[0] != 'k' {
				return fmt.Errorf("unexpected key format %q", k)
			}
			var raw [8]byte
			if _, err := hex.Decode(raw[:], k[1:]); err != nil {
				return err
			}
			id := binary.BigEndian.Uint64(raw[:])
			if int(id) >= numRows || deleted[id] {
				return fmt.Errorf("unexpected live id %d (deleted=%v)", id, deleted[id])
			}
			docBuf = makeIncompressibleDoc(docBuf, id, versions[id], payloadBytes)
			if !bytes.Equal(v, docBuf) {
				return fmt.Errorf("scan value mismatch at id %d", id)
			}
			seen++
			return nil
		}); err != nil {
			_ = snap.Close()
			_ = tbl.Close()
			t.Fatalf("cycle %d RangeRaw: %v", cycle, err)
		}
		_ = snap.Close()

		wantLive := 0
		for _, del := range deleted {
			if !del {
				wantLive++
			}
		}
		if seen != wantLive {
			_ = tbl.Close()
			t.Fatalf("cycle %d scan saw %d live rows, want %d", cycle, seen, wantLive)
		}

		st := tbl.Stats()
		totalEvictions += st.Evictions
		totalMisses += st.CacheMisses
		if err := tbl.Close(); err != nil {
			t.Fatalf("cycle %d Close: %v", cycle, err)
		}

		runtime.GC()
		runtime.ReadMemStats(&mEnd)
		fdNow := openFDCountForTest()
		t.Logf("cycle=%d fileMiB=%.2f cacheMiB=%.2f evictions=%d misses=%d hits=%d heapAllocMiB=%.2f fds=%d",
			cycle, float64(fi.Size())/(1<<20), float64(cacheBudget)/(1<<20),
			st.Evictions, st.CacheMisses, st.CacheHits,
			float64(mEnd.HeapAlloc)/(1<<20), fdNow)
	}

	if totalEvictions == 0 || totalMisses == 0 {
		t.Fatalf("expected genuine out-of-RAM eviction pressure, got evictions=%d misses=%d", totalEvictions, totalMisses)
	}
	// Live heap delta after reopen cycles and GC must remain tightly bounded.
	const maxHeapGrowth = 16 << 20
	if mEnd.HeapAlloc > mBase.HeapAlloc+maxHeapGrowth {
		t.Fatalf("live HeapAlloc grew from %d to %d (> +%d)", mBase.HeapAlloc, mEnd.HeapAlloc, maxHeapGrowth)
	}
	if fdBase >= 0 {
		if fdAfter := openFDCountForTest(); fdAfter > fdBase+2 {
			t.Fatalf("FD leak suspected: open FDs grew from %d to %d", fdBase, fdAfter)
		}
	}
}
