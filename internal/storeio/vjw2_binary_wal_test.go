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

func vjwRaceEnabled() bool {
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

func TestVJWCodecRoundTripAndTypedFields(t *testing.T) {
	t.Parallel()
	var payload []byte
	payload = AppendVJWNull(payload)
	payload = AppendVJWBool(payload, true)
	payload = AppendVJWBool(payload, false)
	payload = AppendVJWInt64(payload, -9876543210123)
	payload = AppendVJWFloat64(payload, 3.141592653589793)
	payload = AppendVJWString(payload, "orders/us-east/2026")
	payload = AppendVJWBytes(payload, []byte{0x00, 0x7f, 0x80, 0xff})

	cases := []struct {
		op  VJWOp
		lsn uint64
		key []byte
		val []byte
	}{
		{VJWOpPut, 1, []byte("k1"), payload},
		{VJWOpDelete, 2, []byte("orders:42"), nil},
		{VJWOpBatch, 1 << 40, nil, []byte{1, 2, 3, 4, 5}},
		{VJWOpPut, 99, []byte("odd"), bytes.Repeat([]byte{0xab}, 777)},
	}

	buf := make([]byte, 0, 4096)
	var err error
	for _, tc := range cases {
		buf, err = EncodeVJWInto(buf, tc.op, tc.lsn, tc.key, tc.val)
		if err != nil {
			t.Fatalf("EncodeVJWInto(%v): %v", tc.op, err)
		}
	}

	var got []VJWRecord
	validEnd, count, err := ScanVJWStream(buf, func(rec VJWRecord) error {
		cp := VJWRecord{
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
		t.Fatalf("ScanVJWStream: %v", err)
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

func TestVJWFailClosedAndTornTailRecovery(t *testing.T) {
	t.Parallel()
	stream := make([]byte, 0, 512)
	var err error
	stream, err = EncodeVJWInto(stream, VJWOpPut, 10, []byte("alpha"), []byte("one"))
	if err != nil {
		t.Fatal(err)
	}
	boundary1 := len(stream)
	stream, err = EncodeVJWInto(stream, VJWOpPut, 11, []byte("beta"), []byte("two-payload"))
	if err != nil {
		t.Fatal(err)
	}
	boundary2 := len(stream)

	// Clean trailing zeros (preallocated WAL tail).
	withZeros := append(append([]byte(nil), stream...), make([]byte, 64)...)
	if end, cnt, err := ScanVJWStream(withZeros, nil); err != nil || end != boundary2 || cnt != 2 {
		t.Fatalf("zero tail: end=%d cnt=%d err=%v, want %d 2 nil", end, cnt, err, boundary2)
	}

	// Torn tail truncation at every byte offset inside frame 2 (including partial magic).
	for cut := boundary1 + 1; cut < boundary2; cut++ {
		end, cnt, err := ScanVJWStream(stream[:cut], nil)
		if err != nil {
			t.Fatalf("torn tail cut=%d unexpected err: %v", cut, err)
		}
		if end != boundary1 || cnt != 1 {
			t.Fatalf("torn tail cut=%d: end=%d cnt=%d, want %d 1", cut, end, cnt, boundary1)
		}
	}

	// Every single-byte bit-flip inside a complete frame must fail closed with ErrVJWCorrupt.
	for pos := 0; pos < len(stream); pos++ {
		corrupt := append([]byte(nil), stream...)
		corrupt[pos] ^= 0x01
		if _, _, err := ScanVJWStream(corrupt, nil); !errors.Is(err, ErrVJWCorrupt) {
			t.Fatalf("bit-flip at %d: got err=%v, want ErrVJWCorrupt", pos, err)
		}
	}

	// Reserved flags != 0 must fail closed even with valid CRCs.
	badFlags := append([]byte(nil), stream...)
	binary.LittleEndian.PutUint16(badFlags[6:8], 1)
	binary.LittleEndian.PutUint32(badFlags[vjwWALHeaderBody:vjwWALHeaderSize], PageChecksum(badFlags[:vjwWALHeaderBody]))
	binary.LittleEndian.PutUint32(badFlags[boundary1-4:boundary1], PageChecksum(badFlags[:boundary1-4]))
	if _, _, err := ScanVJWStream(badFlags, nil); !errors.Is(err, ErrVJWCorrupt) {
		t.Fatalf("bad flags: got %v, want ErrVJWCorrupt", err)
	}

	// Short buffer on encode and invalid op.
	tiny := make([]byte, 0, 8)
	if _, err := EncodeVJWInto(tiny, VJWOpPut, 1, []byte("k"), []byte("v")); !errors.Is(err, ErrVJWShortBuffer) {
		t.Fatalf("short buf: got %v, want ErrVJWShortBuffer", err)
	}
	if _, err := EncodeVJWInto(make([]byte, 0, 64), VJWOp(99), 1, []byte("k"), []byte("v")); !errors.Is(err, ErrVJWInvalidOp) {
		t.Fatalf("invalid op: got %v, want ErrVJWInvalidOp", err)
	}

	// Oversized length guard.
	if _, err := VJWEncodedSize(vjwMaxRecordBytes, 1); !errors.Is(err, ErrVJWRecordTooLarge) {
		t.Fatalf("oversized: got %v, want ErrVJWRecordTooLarge", err)
	}

	// Non-zero garbage byte in trailing zero tail must fail closed.
	dirtyZero := append(append([]byte(nil), stream...), make([]byte, 16)...)
	dirtyZero[boundary2+5] = 0x42
	if _, _, err := ScanVJWStream(dirtyZero, nil); !errors.Is(err, ErrVJWCorrupt) {
		t.Fatalf("dirty zero tail: got %v, want ErrVJWCorrupt", err)
	}
}

func TestVJWCodecZeroAllocsWarm(t *testing.T) {
	if vjwRaceEnabled() {
		t.Skip("alloc count checks run without -race")
	}
	key := []byte("tbl:orders:pk:123456789")
	val := bytes.Repeat([]byte("payload-"), 16)
	buf := make([]byte, 0, 512)
	var rec VJWRecord

	encAllocs := testing.AllocsPerRun(1000, func() {
		out, err := EncodeVJWInto(buf[:0], VJWOpPut, 42, key, val)
		if err != nil {
			t.Fatal(err)
		}
		buf = out
	})
	if encAllocs != 0 {
		t.Fatalf("EncodeVJWInto allocs/run = %.2f, want 0", encAllocs)
	}

	decAllocs := testing.AllocsPerRun(1000, func() {
		if _, err := DecodeVJWInto(buf, &rec); err != nil {
			t.Fatal(err)
		}
	})
	if decAllocs != 0 {
		t.Fatalf("DecodeVJWInto allocs/run = %.2f, want 0", decAllocs)
	}

	// Build a multi-frame buffer and confirm ScanVJWStream runs with 0 allocs warm.
	multi := make([]byte, 0, 16*len(buf))
	for i := 0; i < 16; i++ {
		var err error
		multi, err = EncodeVJWInto(multi, VJWOpPut, uint64(i+1), key, val)
		if err != nil {
			t.Fatal(err)
		}
	}
	scanAllocs := testing.AllocsPerRun(500, func() {
		var seen uint64
		_, cnt, err := ScanVJWStream(multi, func(r VJWRecord) error {
			seen += r.LSN
			return nil
		})
		if err != nil || cnt != 16 || seen != 136 {
			t.Fatalf("scan err=%v cnt=%d seen=%d", err, cnt, seen)
		}
	})
	if scanAllocs != 0 {
		t.Fatalf("ScanVJWStream allocs/run = %.2f, want 0", scanAllocs)
	}
}

func TestVJWGroupWALConcurrentStressAndReopen(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "wal.vjw")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}

	w, err := NewVJWGroupWAL(f, VJWOptions{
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
				lsn, aerr := w.Append(VJWOpPut, key[:], val[:])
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

	// Reopen and verify every single record via ScanVJWStream.
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	found := make(map[uint64]bool, total)
	validEnd, count, err := ScanVJWStream(raw, func(rec VJWRecord) error {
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

func TestVJWGroupWALPoisonOnSyncFailure(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	f, err := os.OpenFile(filepath.Join(dir, "poison.vjw"), os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	sentinel := errors.New("injected fsync failure")
	var calls atomic.Int32
	w, err := NewVJWGroupWAL(f, VJWOptions{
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
	if _, err := w.Append(VJWOpPut, []byte("k"), []byte("v")); !errors.Is(err, sentinel) {
		t.Fatalf("first Append: got %v, want %v", err, sentinel)
	}
	// Subsequent appends must remain poisoned and fail closed.
	if _, err := w.Append(VJWOpPut, []byte("k2"), []byte("v2")); !errors.Is(err, sentinel) {
		t.Fatalf("second Append: got %v, want %v", err, sentinel)
	}
	if err := w.Close(); !errors.Is(err, sentinel) {
		t.Fatalf("Close: got %v, want %v", err, sentinel)
	}
}

func FuzzVJWCodec(f *testing.F) {
	seed := make([]byte, 0, 256)
	seed, _ = EncodeVJWInto(seed, VJWOpPut, 1, []byte("k"), []byte("val"))
	seed, _ = EncodeVJWInto(seed, VJWOpDelete, 2, []byte("k2"), nil)
	f.Add(seed)
	f.Add([]byte("VJW"))
	f.Add([]byte{0, 0, 0, 0, 0})
	f.Add([]byte("VJW\x01\x01\x00\x00"))

	var rec VJWRecord
	var rt []byte
	f.Fuzz(func(t *testing.T, data []byte) {
		n, err := DecodeVJWInto(data, &rec)
		if err == nil {
			if n <= 0 || n > len(data) {
				t.Fatalf("invalid consumed=%d len=%d", n, len(data))
			}
			if cap(rt) < n {
				rt = make([]byte, 0, n)
			}
			rt, err = EncodeVJWInto(rt[:0], rec.Op, rec.LSN, rec.Key, rec.Val)
			if err != nil {
				t.Fatalf("re-encode valid frame failed: %v", err)
			}
			if !bytes.Equal(rt, data[:n]) {
				t.Fatalf("round-trip byte mismatch")
			}
		}
		_, _, _ = ScanVJWStream(data, nil)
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

func BenchmarkVJWCodecEncodeDecode(b *testing.B) {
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
	binVal = AppendVJWInt64(binVal, jrec.ID)
	binVal = AppendVJWFloat64(binVal, jrec.Price)
	binVal = AppendVJWBool(binVal, jrec.Paid)
	binVal = AppendVJWString(binVal, jrec.Note)

	vjwFrame := make([]byte, 0, 256)
	vjwFrame, err = EncodeVJWInto(vjwFrame, VJWOpPut, jrec.LSN, key, binVal)
	if err != nil {
		b.Fatal(err)
	}

	// Compare against a single-entry VJW batch VRED record for baseline sizing.
	vjwBatchPadded := alignSector(len(key)+len(binVal)+vjwBatchHeaderSize+RecoveryJournalRecordPrefixSize+RecoveryJournalRecordTrailerSize, 4096)
	b.ReportMetric(float64(len(jsonBytes)), "json_B/rec")
	b.ReportMetric(float64(len(vjwFrame)), "vjw_B/rec")
	b.ReportMetric(float64(vjwBatchPadded), "vjw_batch_sector_B/rec")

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

	b.Run("VJWEncodeInto", func(b *testing.B) {
		dst := make([]byte, 0, 256)
		b.ReportAllocs()
		b.SetBytes(int64(len(vjwFrame)))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out, err := EncodeVJWInto(dst[:0], VJWOpPut, uint64(i), key, binVal)
			if err != nil || len(out) == 0 {
				b.Fatal(err)
			}
		}
	})

	b.Run("VJWDecodeInto", func(b *testing.B) {
		var rec VJWRecord
		b.ReportAllocs()
		b.SetBytes(int64(len(vjwFrame)))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := DecodeVJWInto(vjwFrame, &rec); err != nil {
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

func BenchmarkVJWGroupCommitStrictFsync(b *testing.B) {
	key := []byte("tbl:orders:pk:000012345")
	val := bytes.Repeat([]byte("v"), 96)

	for _, clients := range []int{1, 8, 32, 64} {
		clients := clients
		b.Run(fmt.Sprintf("clients=%d", clients), func(b *testing.B) {
			path := filepath.Join(b.TempDir(), "bench.vjw")
			f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
			if err != nil {
				b.Fatal(err)
			}
			w, err := NewVJWGroupWAL(f, VJWOptions{
				RingBytes: DefaultVJWRingBytes,
				MaxSlots:  DefaultVJWMaxSlots,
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
						if _, err := w.Append(VJWOpPut, key, val); err != nil {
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
