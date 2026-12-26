package seglog

import (
	"encoding/binary"
	"errors"
	"math"
	"os"
	"testing"
	"time"
)

func TestUvarintBytesParity(t *testing.T) {
	loopLen := func(value uint64) int {
		n := 1
		for value >= 0x80 {
			value >>= 7
			n++
		}
		return n
	}
	for shift := range 64 {
		base := uint64(1) << shift
		for _, v := range []uint64{base - 1, base, base + 1} {
			if got, want := uvarintBytes(v), loopLen(v); got != want {
				t.Fatalf("uvarintBytes(%#x) = %d, want %d", v, got, want)
			}
		}
	}
	if got, want := uvarintBytes(math.MaxUint64), loopLen(math.MaxUint64); got != want {
		t.Fatalf("uvarintBytes(MaxUint64) = %d, want %d", got, want)
	}
}

func TestPersistWaveAndLookupWarmZeroAllocs(t *testing.T) {
	dir := t.TempDir()
	e, err := CreateEngineAuthenticated(dir, testLogID, testAuthKey, 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	e.SetDataSyncForTesting(func(*os.File) error { return nil })
	e.writeAt = func(_ *os.File, b []byte, _ int64) (int, error) { return len(b), nil }
	if err := e.Reserve(64<<10, 4096, 128); err != nil {
		t.Fatal(err)
	}
	const groups = 4
	for g := uint64(1); g <= groups; g++ {
		if err := e.ReserveGroup(g, 128); err != nil {
			t.Fatal(err)
		}
	}
	payload := make([]byte, 128)
	batches := make([]ReadyBatch, groups)
	for i := range groups {
		g := uint64(i + 1)
		var rd [16]byte
		rd[0] = byte(g)
		batches[i] = ReadyBatch{
			GroupID:         g,
			NodeIncarnation: 1,
			ReadyID:         1,
			ReadyDigest:     rd,
			Hard:            &HardState{Term: 1, Commit: 1},
			Entries:         []Entry{{Index: 1, Term: 1, Data: payload}},
		}
	}
	var seq uint64
	step := func() {
		seq++
		var wID WaveID
		binary.LittleEndian.PutUint64(wID[:8], seq)
		for i := range batches {
			batches[i].ReadyID = seq
			batches[i].Hard.Commit = seq
			batches[i].Entries[0].Index = seq
		}
		if err := e.PersistWave(Wave{ID: wID, Batches: batches}); err != nil {
			t.Fatalf("PersistWave seq=%d: %v", seq, err)
		}
	}
	step()
	if a := testing.AllocsPerRun(64, step); a != 0 {
		t.Fatalf("PersistWave warm allocated %v times, want 0", a)
	}
	e.metaMu.Lock()
	loc := e.groups[1].Entries[0]
	e.metaMu.Unlock()
	if loc.Bytes == 0 {
		t.Fatal("expected non-empty entry")
	}
	if a := testing.AllocsPerRun(100, func() {
		_, _, _, ok, lerr := e.LookupExact(1, 1)
		if lerr != nil || !ok {
			t.Fatalf("LookupExact ok=%v err=%v", ok, lerr)
		}
	}); a != 0 {
		t.Fatalf("LookupExact warm allocated %v times, want 0", a)
	}
}

func BenchmarkPersistWaveWarm(b *testing.B) {
	for _, tc := range []struct {
		name   string
		groups int
	}{
		{"groups_1", 1},
		{"groups_4", 4},
		{"groups_8", 8},
	} {
		b.Run(tc.name, func(b *testing.B) {
			dir := b.TempDir()
			e, err := CreateEngineAuthenticated(dir, testLogID, testAuthKey, 64<<20)
			if err != nil {
				b.Fatal(err)
			}
			defer e.Close()
			e.SetDataSyncForTesting(func(*os.File) error { return nil })
			e.writeAt = func(_ *os.File, p []byte, _ int64) (int, error) { return len(p), nil }
			const maxGroupEntries = 1024
			if err := e.Reserve(64<<10, maxGroupEntries*(tc.groups*4+4), 128); err != nil {
				b.Fatal(err)
			}
			for g := uint64(1); g <= uint64(tc.groups); g++ {
				if err := e.ReserveGroup(g, maxGroupEntries); err != nil {
					b.Fatal(err)
				}
			}
			payload := make([]byte, 128)
			batches := make([]ReadyBatch, tc.groups)
			for i := range tc.groups {
				g := uint64(i + 1)
				var rd [16]byte
				rd[0] = byte(g)
				batches[i] = ReadyBatch{
					GroupID:         g,
					NodeIncarnation: 1,
					ReadyID:         1,
					ReadyDigest:     rd,
					Hard:            &HardState{Term: 1, Commit: 1},
					Entries:         []Entry{{Index: 1, Term: 1, Data: payload}},
				}
			}
			var waveSeq, entryIdx uint64
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				waveSeq++
				entryIdx++
				var wID WaveID
				binary.LittleEndian.PutUint64(wID[:8], waveSeq)
				for i := range batches {
					batches[i].ReadyID = waveSeq
					batches[i].Hard.Commit = entryIdx
					batches[i].Entries[0].Index = entryIdx
				}
				if err := e.PersistWave(Wave{ID: wID, Batches: batches}); err != nil {
					b.Fatalf("PersistWave wave=%d idx=%d: %v", waveSeq, entryIdx, err)
				}
				if entryIdx%maxGroupEntries == 0 {
					b.StopTimer()
					waveSeq++
					var twID WaveID
					binary.LittleEndian.PutUint64(twID[:8], waveSeq)
					for i := range batches {
						batches[i].ReadyID = waveSeq
						batches[i].TruncateIndex = entryIdx
						batches[i].TruncateTerm = 1
						batches[i].Entries = nil
						batches[i].Hard = nil
					}
					if err := e.PersistWave(Wave{ID: twID, Batches: batches}); err != nil {
						b.Fatalf("truncate wave=%d idx=%d: %v", waveSeq, entryIdx, err)
					}
					for attempt := 0; ; attempt++ {
						err := e.Rotate(nil)
						if !errors.Is(err, ErrBackpressure) {
							if err != nil {
								b.Fatal(err)
							}
							break
						}
						if err := e.WaitSeal(); err != nil {
							b.Fatal(err)
						}
						if attempt >= 2000 {
							b.Fatalf("Rotate stayed backpressured: %v", err)
						}
						// Autonomous maintenance ticker can start prefix reclamation
						// between rotations; yield until it clears maintenanceBusy.
						time.Sleep(500 * time.Microsecond)
					}
					if err := e.WaitSeal(); err != nil {
						b.Fatal(err)
					}
					for i := range batches {
						batches[i].TruncateIndex = 0
						batches[i].TruncateTerm = 0
						batches[i].Entries = []Entry{{Index: entryIdx + 1, Term: 1, Data: payload}}
						batches[i].Hard = &HardState{Term: 1, Commit: entryIdx}
					}
					b.StartTimer()
				}
			}
		})
	}
}

func BenchmarkLookupExactWarm(b *testing.B) {
	dir := b.TempDir()
	e, err := CreateEngineAuthenticated(dir, testLogID, testAuthKey, 64<<20)
	if err != nil {
		b.Fatal(err)
	}
	defer e.Close()
	e.SetDataSyncForTesting(func(*os.File) error { return nil })
	if err := e.Reserve(64<<10, 4096, 128); err != nil {
		b.Fatal(err)
	}
	if err := e.ReserveGroup(1, 256); err != nil {
		b.Fatal(err)
	}
	var wID WaveID
	wID[0] = 1
	var rd [16]byte
	rd[0] = 1
	if err := e.PersistWave(Wave{
		ID: wID,
		Batches: []ReadyBatch{{
			GroupID:         1,
			NodeIncarnation: 1,
			ReadyID:         1,
			ReadyDigest:     rd,
			Hard:            &HardState{Term: 1, Commit: 1},
			Entries:         []Entry{{Index: 1, Term: 1, Data: make([]byte, 128)}},
		}},
	}); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		_, _, _, ok, err := e.LookupExact(1, 1)
		if err != nil || !ok {
			b.Fatalf("LookupExact ok=%v err=%v", ok, err)
		}
	}
}

func BenchmarkRotateWarm(b *testing.B) {
	dir := b.TempDir()
	e, err := CreateEngineAuthenticated(dir, testLogID, testAuthKey, 1<<20)
	if err != nil {
		b.Fatal(err)
	}
	defer e.Close()
	e.SetDataSyncForTesting(func(*os.File) error { return nil })
	if err := e.Reserve(64<<10, 2048, 128); err != nil {
		b.Fatal(err)
	}
	if err := e.ReserveGroup(1, 128); err != nil {
		b.Fatal(err)
	}
	var rd [16]byte
	rd[0] = 1
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		seq := uint64(i + 1)
		var wID WaveID
		binary.LittleEndian.PutUint64(wID[:8], seq)
		if err := e.PersistWave(Wave{
			ID: wID,
			Batches: []ReadyBatch{{
				GroupID:         1,
				NodeIncarnation: 1,
				ReadyID:         seq,
				ReadyDigest:     rd,
				Hard:            &HardState{Term: 1, Commit: seq},
				Entries:         []Entry{{Index: seq, Term: 1, Data: []byte("x")}},
			}},
		}); err != nil {
			b.Fatal(err)
		}
		if err := e.Rotate(nil); err != nil {
			b.Fatal(err)
		}
		if err := e.WaitSeal(); err != nil {
			b.Fatal(err)
		}
	}
}
