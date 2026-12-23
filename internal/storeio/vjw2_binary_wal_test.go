package storeio

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"testing"
)

func vjw2RaceEnabled() bool {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return false
	}
	for _, s := range bi.Settings {
		if s.Key == "-race" && s.Value == "true" {
			return true
		}
	}
	return false
}

func TestVJW2CodecRoundTripAndTypedFields(t *testing.T) {
	t.Parallel()
	var payload []byte
	payload = AppendVJW2Null(payload)
	payload = AppendVJW2Bool(payload, true)
	payload = AppendVJW2Bool(payload, false)
	payload = AppendVJW2Int64(payload, -9876543210123)
	payload = AppendVJW2Float64(payload, 3.141592653589793)
	payload = AppendVJW2String(payload, "orders/us-east/2026")
	payload = AppendVJW2Bytes(payload, []byte{0x00, 0x7f, 0x80, 0xff})

	cases := []struct {
		op  VJW2Op
		lsn uint64
		key []byte
		val []byte
	}{
		{VJW2OpPut, 1, []byte("k1"), payload},
		{VJW2OpDelete, 2, []byte("orders:42"), nil},
		{VJW2OpBatch, 1 << 40, nil, []byte{1, 2, 3, 4, 5}},
		{VJW2OpPut, 99, []byte("odd"), bytes.Repeat([]byte{0xab}, 777)},
	}

	buf := make([]byte, 0, 4096)
	var err error
	for _, tc := range cases {
		buf, err = EncodeVJW2Into(buf, tc.op, tc.lsn, tc.key, tc.val)
		if err != nil {
			t.Fatalf("EncodeVJW2Into(%v): %v", tc.op, err)
		}
	}

	var got []VJW2Record
	validEnd, count, err := ScanVJW2Stream(buf, func(rec VJW2Record) error {
		cp := VJW2Record{
			Op:    rec.Op,
			Flags: rec.Flags,
			LSN:   rec.LSN,
			Key:   append([]byte(nil), rec.Key...),
			Val:   append([]byte(nil), rec.Val...),
		}
		got = append(got, cp)
		return nil
	})
	if err != nil {
		t.Fatalf("ScanVJW2Stream: %v", err)
	}
	if validEnd != len(buf) || count != uint64(len(cases)) {
		t.Fatalf("got validEnd=%d count=%d, want %d %d", validEnd, count, len(buf), len(cases))
	}
	for i, tc := range cases {
		g := got[i]
		if g.Op != tc.op || g.LSN != tc.lsn || g.Flags != 0 || !bytes.Equal(g.Key, tc.key) || !bytes.Equal(g.Val, tc.val) {
			t.Fatalf("record %d mismatch: got %+v want %+v", i, g, tc)
		}
	}
}

func TestVJW2FailClosedAndTornTailRecovery(t *testing.T) {
	t.Parallel()
	stream := make([]byte, 0, 512)
	var err error
	stream, err = EncodeVJW2Into(stream, VJW2OpPut, 10, []byte("alpha"), []byte("one"))
	if err != nil {
		t.Fatal(err)
	}
	boundary1 := len(stream)
	stream, err = EncodeVJW2Into(stream, VJW2OpPut, 11, []byte("beta"), []byte("two-payload"))
	if err != nil {
		t.Fatal(err)
	}
	boundary2 := len(stream)

	// Clean trailing zeros (preallocated WAL tail).
	withZeros := append(append([]byte(nil), stream...), make([]byte, 64)...)
	if end, cnt, err := ScanVJW2Stream(withZeros, nil); err != nil || end != boundary2 || cnt != 2 {
		t.Fatalf("zero tail: end=%d cnt=%d err=%v, want %d 2 nil", end, cnt, err, boundary2)
	}

	// Torn tail truncation at every byte offset inside frame 2 (including partial magic).
	for cut := boundary1 + 1; cut < boundary2; cut++ {
		end, cnt, err := ScanVJW2Stream(stream[:cut], nil)
		if err != nil {
			t.Fatalf("torn tail cut=%d unexpected err: %v", cut, err)
		}
		if end != boundary1 || cnt != 1 {
			t.Fatalf("torn tail cut=%d: end=%d cnt=%d, want %d 1", cut, end, cnt, boundary1)
		}
	}

	// Every single-byte bit-flip inside a complete frame must fail closed with ErrVJW2Corrupt.
	for pos := 0; pos < len(stream); pos++ {
		corrupt := append([]byte(nil), stream...)
		corrupt[pos] ^= 0x01
		if _, _, err := ScanVJW2Stream(corrupt, nil); !errors.Is(err, ErrVJW2Corrupt) {
			t.Fatalf("bit-flip at %d: got err=%v, want ErrVJW2Corrupt", pos, err)
		}
	}

	// Reserved flags != 0 must fail closed even with valid CRCs.
	badFlags := append([]byte(nil), stream...)
	binary.LittleEndian.PutUint16(badFlags[6:8], 1)
	binary.LittleEndian.PutUint32(badFlags[vjw2HeaderBody:vjw2HeaderSize], PageChecksum(badFlags[:vjw2HeaderBody]))
	binary.LittleEndian.PutUint32(badFlags[boundary1-4:boundary1], PageChecksum(badFlags[:boundary1-4]))
	if _, _, err := ScanVJW2Stream(badFlags, nil); !errors.Is(err, ErrVJW2Corrupt) {
		t.Fatalf("bad flags: got %v, want ErrVJW2Corrupt", err)
	}

	// Short buffer on encode and invalid op.
	tiny := make([]byte, 0, 8)
	if _, err := EncodeVJW2Into(tiny, VJW2OpPut, 1, []byte("k"), []byte("v")); !errors.Is(err, ErrVJW2ShortBuffer) {
		t.Fatalf("short buf: got %v, want ErrVJW2ShortBuffer", err)
	}
	if _, err := EncodeVJW2Into(make([]byte, 0, 64), VJW2Op(99), 1, []byte("k"), []byte("v")); !errors.Is(err, ErrVJW2InvalidOp) {
		t.Fatalf("invalid op: got %v, want ErrVJW2InvalidOp", err)
	}

	// Oversized length guard.
	if _, err := VJW2EncodedSize(vjw2MaxRecordBytes, 1); !errors.Is(err, ErrVJW2RecordTooLarge) {
		t.Fatalf("oversized: got %v, want ErrVJW2RecordTooLarge", err)
	}

	// Non-zero garbage byte in trailing zero tail must fail closed.
	dirtyZero := append(append([]byte(nil), stream...), make([]byte, 16)...)
	dirtyZero[boundary2+5] = 0x42
	if _, _, err := ScanVJW2Stream(dirtyZero, nil); !errors.Is(err, ErrVJW2Corrupt) {
		t.Fatalf("dirty zero tail: got %v, want ErrVJW2Corrupt", err)
	}
}

func TestVJW2CodecZeroAllocsWarm(t *testing.T) {
	if vjw2RaceEnabled() {
		t.Skip("alloc count checks run without -race")
	}
	key := []byte("tbl:orders:pk:123456789")
	val := bytes.Repeat([]byte("payload-"), 16)
	buf := make([]byte, 0, 512)
	var rec VJW2Record

	encAllocs := testing.AllocsPerRun(1000, func() {
		out, err := EncodeVJW2Into(buf[:0], VJW2OpPut, 42, key, val)
		if err != nil {
			t.Fatal(err)
		}
		buf = out
	})
	if encAllocs != 0 {
		t.Fatalf("EncodeVJW2Into allocs/run = %.2f, want 0", encAllocs)
	}

	decAllocs := testing.AllocsPerRun(1000, func() {
		if _, err := DecodeVJW2Into(buf, &rec); err != nil {
			t.Fatal(err)
		}
	})
	if decAllocs != 0 {
		t.Fatalf("DecodeVJW2Into allocs/run = %.2f, want 0", decAllocs)
	}

	// Build a multi-frame buffer and confirm ScanVJW2Stream runs with 0 allocs warm.
	multi := make([]byte, 0, 16*len(buf))
	for i := 0; i < 16; i++ {
		var err error
		multi, err = EncodeVJW2Into(multi, VJW2OpPut, uint64(i+1), key, val)
		if err != nil {
			t.Fatal(err)
		}
	}
	scanAllocs := testing.AllocsPerRun(500, func() {
		var seen uint64
		_, cnt, err := ScanVJW2Stream(multi, func(r VJW2Record) error {
			seen += r.LSN
			return nil
		})
		if err != nil || cnt != 16 || seen != 136 {
			t.Fatalf("scan err=%v cnt=%d seen=%d", err, cnt, seen)
		}
	})
	if scanAllocs != 0 {
		t.Fatalf("ScanVJW2Stream allocs/run = %.2f, want 0", scanAllocs)
	}
}

func TestVJW2GroupWALConcurrentStressAndReopen(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "wal.vjw2")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}

	w, err := NewVJW2GroupWAL(f, VJW2Options{
		RingBytes: 1 << 20,
		MaxSlots:  256,
		PowerSafe: true,
		OwnsFile:  true,
	})
	if err != nil {
		t.Fatal(err)
	}

	const writers = 64
	const perWriter = 16
	const total = writers * perWriter

	var wg sync.WaitGroup
	wg.Add(writers)
	errCh := make(chan error, writers)
	var seenLSN sync.Map

	for gid := 0; gid < writers; gid++ {
		gid := gid
		go func() {
			defer wg.Done()
			var key [16]byte
			var val [64]byte
			for i := 0; i < perWriter; i++ {
				binary.LittleEndian.PutUint64(key[0:8], uint64(gid))
				binary.LittleEndian.PutUint64(key[8:16], uint64(i))
				binary.LittleEndian.PutUint64(val[0:8], uint64(gid*1000+i))
				lsn, aerr := w.Append(VJW2OpPut, key[:], val[:])
				if aerr != nil {
					errCh <- aerr
					return
				}
				if _, dup := seenLSN.LoadOrStore(lsn, struct{}{}); dup {
					errCh <- fmt.Errorf("duplicate LSN %d", lsn)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for aerr := range errCh {
		t.Fatalf("concurrent append failed: %v", aerr)
	}

	stats := w.Stats()
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Idempotent Close.
	if err := w.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if stats.Records != total {
		t.Fatalf("stats.Records=%d, want %d", stats.Records, total)
	}
	if stats.Syncs >= total {
		t.Fatalf("expected group-commit batching: records=%d syncs=%d", stats.Records, stats.Syncs)
	}
	t.Logf("stress: writers=%d records=%d syncs=%d ops/sync=%.2f bytes=%d",
		writers, stats.Records, stats.Syncs, float64(stats.Records)/float64(stats.Syncs), stats.BytesWritten)

	// Reopen and verify every single record via ScanVJW2Stream.
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	found := make(map[uint64]bool, total)
	validEnd, count, err := ScanVJW2Stream(raw, func(rec VJW2Record) error {
		if len(rec.Key) != 16 || len(rec.Val) != 64 {
			return fmt.Errorf("bad lens k=%d v=%d", len(rec.Key), len(rec.Val))
		}
		gid := binary.LittleEndian.Uint64(rec.Key[0:8])
		i := binary.LittleEndian.Uint64(rec.Key[8:16])
		gotTag := binary.LittleEndian.Uint64(rec.Val[0:8])
		if gotTag != gid*1000+i {
			return fmt.Errorf("corrupt value tag=%d want=%d", gotTag, gid*1000+i)
		}
		found[rec.LSN] = true
		return nil
	})
	if err != nil {
		t.Fatalf("reopen scan: %v", err)
	}
	if validEnd != len(raw) || count != total || len(found) != total {
		t.Fatalf("reopen mismatch: validEnd=%d/%d count=%d unique=%d want=%d",
			validEnd, len(raw), count, len(found), total)
	}
}

func TestVJW2GroupWALPoisonOnSyncFailure(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	f, err := os.OpenFile(filepath.Join(dir, "poison.vjw2"), os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	sentinel := errors.New("injected fsync failure")
	var calls atomic.Int32
	w, err := NewVJW2GroupWAL(f, VJW2Options{
		RingBytes: 64 << 10,
		MaxSlots:  32,
		OwnsFile:  true,
		syncFunc: func(_ *os.File) error {
			if calls.Add(1) == 1 {
				return sentinel
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Append(VJW2OpPut, []byte("k"), []byte("v")); !errors.Is(err, sentinel) {
		t.Fatalf("first Append: got %v, want %v", err, sentinel)
	}
	// Subsequent appends must remain poisoned and fail closed.
	if _, err := w.Append(VJW2OpPut, []byte("k2"), []byte("v2")); !errors.Is(err, sentinel) {
		t.Fatalf("second Append: got %v, want %v", err, sentinel)
	}
	if err := w.Close(); !errors.Is(err, sentinel) {
		t.Fatalf("Close: got %v, want %v", err, sentinel)
	}
}

func FuzzVJW2Codec(f *testing.F) {
	seed := make([]byte, 0, 256)
	seed, _ = EncodeVJW2Into(seed, VJW2OpPut, 1, []byte("k"), []byte("val"))
	seed, _ = EncodeVJW2Into(seed, VJW2OpDelete, 2, []byte("k2"), nil)
	f.Add(seed)
	f.Add([]byte("VJW"))
	f.Add([]byte{0, 0, 0, 0, 0})
	f.Add([]byte("VJW2\x01\x01\x00\x00"))

	var rec VJW2Record
	var rt []byte
	f.Fuzz(func(t *testing.T, data []byte) {
		n, err := DecodeVJW2Into(data, &rec)
		if err == nil {
			if n <= 0 || n > len(data) {
				t.Fatalf("invalid consumed=%d len=%d", n, len(data))
			}
			if cap(rt) < n {
				rt = make([]byte, 0, n)
			}
			rt, err = EncodeVJW2Into(rt[:0], rec.Op, rec.LSN, rec.Key, rec.Val)
			if err != nil {
				t.Fatalf("re-encode valid frame failed: %v", err)
			}
			if !bytes.Equal(rt, data[:n]) {
				t.Fatalf("round-trip byte mismatch")
			}
		}
		_, _, _ = ScanVJW2Stream(data, nil)
	})
}

type jsonWALRecord struct {
	Op    string  `json:"op"`
	LSN   uint64  `json:"lsn"`
	Key   string  `json:"key"`
	ID    int64   `json:"id"`
	Price float64 `json:"price"`
	Paid  bool    `json:"paid"`
	Note  string  `json:"note"`
}

func BenchmarkVJW2CodecEncodeDecode(b *testing.B) {
	key := []byte("orders:2026:000123456")
	jrec := jsonWALRecord{
		Op:    "put",
		LSN:   424242,
		Key:   string(key),
		ID:    9988776655,
		Price: 149.95,
		Paid:  true,
		Note:  "express-shipping-us-east",
	}
	jsonBytes, err := json.Marshal(jrec)
	if err != nil {
		b.Fatal(err)
	}

	var binVal []byte
	binVal = AppendVJW2Int64(binVal, jrec.ID)
	binVal = AppendVJW2Float64(binVal, jrec.Price)
	binVal = AppendVJW2Bool(binVal, jrec.Paid)
	binVal = AppendVJW2String(binVal, jrec.Note)

	vjw2Frame := make([]byte, 0, 256)
	vjw2Frame, err = EncodeVJW2Into(vjw2Frame, VJW2OpPut, jrec.LSN, key, binVal)
	if err != nil {
		b.Fatal(err)
	}

	// Compare against a single-entry VJW1 VRED record for baseline sizing.
	vjw1Padded := alignSector(len(key)+len(binVal)+vjw1HeaderSize+RecoveryJournalRecordPrefixSize+RecoveryJournalRecordTrailerSize, 4096)
	b.ReportMetric(float64(len(jsonBytes)), "json_B/rec")
	b.ReportMetric(float64(len(vjw2Frame)), "vjw2_B/rec")
	b.ReportMetric(float64(vjw1Padded), "vjw1_sector_B/rec")

	b.Run("JSONMarshal", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(jsonBytes)))
		for i := 0; i < b.N; i++ {
			out, err := json.Marshal(jrec)
			if err != nil || len(out) == 0 {
				b.Fatal(err)
			}
		}
	})

	b.Run("VJW2EncodeInto", func(b *testing.B) {
		dst := make([]byte, 0, 256)
		b.ReportAllocs()
		b.SetBytes(int64(len(vjw2Frame)))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out, err := EncodeVJW2Into(dst[:0], VJW2OpPut, uint64(i), key, binVal)
			if err != nil || len(out) == 0 {
				b.Fatal(err)
			}
		}
	})

	b.Run("VJW2DecodeInto", func(b *testing.B) {
		var rec VJW2Record
		b.ReportAllocs()
		b.SetBytes(int64(len(vjw2Frame)))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := DecodeVJW2Into(vjw2Frame, &rec); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func alignSector(n, sector int) int {
	if n%sector == 0 {
		return n
	}
	return n + (sector - n%sector)
}

func BenchmarkVJW2GroupCommitStrictFsync(b *testing.B) {
	key := []byte("tbl:orders:pk:000012345")
	val := bytes.Repeat([]byte("v"), 96)

	for _, clients := range []int{1, 8, 32, 64} {
		clients := clients
		b.Run(fmt.Sprintf("clients=%d", clients), func(b *testing.B) {
			path := filepath.Join(b.TempDir(), "bench.vjw2")
			f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
			if err != nil {
				b.Fatal(err)
			}
			w, err := NewVJW2GroupWAL(f, VJW2Options{
				RingBytes: DefaultVJW2RingBytes,
				MaxSlots:  DefaultVJW2MaxSlots,
				PowerSafe: true,
				OwnsFile:  true,
			})
			if err != nil {
				b.Fatal(err)
			}
			defer w.Close()

			b.ReportAllocs()
			b.ResetTimer()
			var wg sync.WaitGroup
			wg.Add(clients)
			perClient := b.N / clients
			if perClient < 1 {
				perClient = 1
			}
			for c := 0; c < clients; c++ {
				go func() {
					defer wg.Done()
					for i := 0; i < perClient; i++ {
						if _, err := w.Append(VJW2OpPut, key, val); err != nil {
							b.Error(err)
							return
						}
					}
				}()
			}
			wg.Wait()
			b.StopTimer()
			st := w.Stats()
			if st.Syncs > 0 {
				b.ReportMetric(float64(st.Records)/float64(st.Syncs), "ops/sync")
			}
			b.ReportMetric(float64(clients*perClient)/b.Elapsed().Seconds(), "tps")
		})
	}
}
