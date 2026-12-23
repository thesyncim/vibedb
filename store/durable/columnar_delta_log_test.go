package durable

import (
	"math"
	"math/rand/v2"
	"sync"
	"testing"
)

func TestColumnarDeltaLogTimeTravelParityAndEdgeCases(t *testing.T) {
	const (
		numCols = 8
		numRows = 64
		numTx   = 300
	)
	log, err := NewColumnarDeltaLog(numCols, numRows)
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewPCG(17, 53))

	// Initialize base table at tx=1.
	rows := make([][]ColumnarDeltaCell, numRows)
	exists := make([]bool, numRows)
	for r := range numRows {
		rows[r] = []ColumnarDeltaCell{
			DeltaInt64Cell(int64(r)),
			DeltaInt64Cell(int64(r * 10)),
			DeltaFloat64Cell(float64(r) * 0.5),
			DeltaBoolCell(r%2 == 0),
			DeltaNullCell(),
			DeltaInt64Cell(1000 + int64(r)),
			DeltaFloat64Cell(math.Copysign(0, -1)),
			DeltaInt64Cell(math.MinInt64),
		}
		exists[r] = true
	}

	type snap struct {
		tx     uint64
		rows   [][]ColumnarDeltaCell
		exists []bool
	}
	cloneSnap := func(tx uint64) snap {
		cp := make([][]ColumnarDeltaCell, numRows)
		for r := range numRows {
			cp[r] = append([]ColumnarDeltaCell(nil), rows[r]...)
		}
		return snap{tx: tx, rows: cp, exists: append([]bool(nil), exists...)}
	}
	snaps := []snap{cloneSnap(1)}

	for tx := uint64(2); tx <= numTx; tx++ {
		r := uint32(rng.IntN(numRows))
		switch action := rng.IntN(10); {
		case !exists[r] || action == 0 && !exists[r]:
			if err := log.RecordInsert(r, tx); err != nil {
				t.Fatalf("tx %d insert: %v", tx, err)
			}
			exists[r] = true
			for c := range numCols {
				rows[r][c] = DeltaInt64Cell(int64(tx)*100 + int64(c))
			}
		case action == 1:
			if err := log.RecordDelete(r, tx, rows[r]); err != nil {
				t.Fatalf("tx %d delete: %v", tx, err)
			}
			exists[r] = false
			for c := range numCols {
				rows[r][c] = DeltaNullCell()
			}
		default:
			old := append([]ColumnarDeltaCell(nil), rows[r]...)
			var mask uint64
			changes := 1 + rng.IntN(3)
			for range changes {
				col := rng.IntN(numCols)
				mask |= 1 << uint(col)
				switch rng.IntN(6) {
				case 0:
					rows[r][col] = DeltaNullCell()
				case 1:
					rows[r][col] = DeltaInt64Cell(old[col].BitsAsInt64() + int64(rng.IntN(9)-4))
				case 2:
					switch rng.IntN(3) {
					case 0:
						rows[r][col] = DeltaInt64Cell(math.MinInt64)
					case 1:
						rows[r][col] = DeltaInt64Cell(math.MaxInt64)
					default:
						rows[r][col] = DeltaInt64Cell(0)
					}
				case 3:
					if rng.IntN(4) == 0 {
						rows[r][col] = DeltaFloat64Cell(math.NaN())
					} else {
						rows[r][col] = DeltaFloat64Cell(float64(rng.IntN(1000)) / 4.0)
					}
				case 4:
					rows[r][col] = DeltaBoolCell(rng.IntN(2) == 0)
				case 5:
					// Deliberate no-op check.
					rows[r][col] = old[col]
				}
			}
			if err := log.RecordUpdate(r, tx, mask, old, rows[r]); err != nil {
				t.Fatalf("tx %d update: %v", tx, err)
			}
		}
		if tx%10 == 0 || tx == numTx {
			snaps = append(snaps, cloneSnap(tx))
		}
	}

	// Verify exact ReadRowAtTx, ReadColumnAtTx, and ScanColumnAtTx across every snapshot.
	verifyLog := func(name string, target *ColumnarDeltaLog) {
		dst := make([]ColumnarDeltaCell, numCols)
		baseCol := make([]ColumnarDeltaCell, numRows)
		scanDst := make([]ColumnarDeltaCell, numRows)
		for _, sn := range snaps {
			for r := range numRows {
				gotExists, err := target.ReadRowAtTx(uint32(r), sn.tx, rows[r], exists[r], dst)
				if err != nil {
					t.Fatalf("%s tx=%d row=%d err=%v", name, sn.tx, r, err)
				}
				if gotExists != sn.exists[r] {
					t.Fatalf("%s tx=%d row=%d exists=%v want %v", name, sn.tx, r, gotExists, sn.exists[r])
				}
				if !gotExists {
					continue
				}
				for c := range numCols {
					if !dst[c].Equal(sn.rows[r][c]) {
						t.Fatalf("%s tx=%d row=%d col=%d got=%+v want=%+v", name, sn.tx, r, c, dst[c], sn.rows[r][c])
					}
					gotC, err := target.ReadColumnAtTx(uint32(r), c, sn.tx, rows[r][c])
					if err != nil || !gotC.Equal(sn.rows[r][c]) {
						t.Fatalf("%s ReadColumnAtTx tx=%d r=%d c=%d got=%+v err=%v want=%+v",
							name, sn.tx, r, c, gotC, err, sn.rows[r][c])
					}
				}
			}
			// Forward MVCC column scan parity (for rows live in snapshot).
			for c := range numCols {
				for r := range numRows {
					baseCol[r] = rows[r][c]
				}
				if err := target.ScanColumnAtTx(c, sn.tx, baseCol, scanDst); err != nil {
					t.Fatalf("%s ScanColumnAtTx tx=%d c=%d: %v", name, sn.tx, c, err)
				}
				for r := range numRows {
					if sn.exists[r] && !scanDst[r].Equal(sn.rows[r][c]) {
						t.Fatalf("%s ScanColumnAtTx tx=%d r=%d c=%d got=%+v want=%+v",
							name, sn.tx, r, c, scanDst[r], sn.rows[r][c])
					}
				}
			}
		}
	}

	verifyLog("live", log)

	// Serialize, verify fail-closed corruption matrix, and reopen.
	raw, err := log.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := UnmarshalColumnarDeltaLog(raw)
	if err != nil {
		t.Fatal(err)
	}
	verifyLog("reopened", reopened)

	// Corruption matrix.
	badMagic := append([]byte(nil), raw...)
	badMagic[0] ^= 0xff
	if _, err := UnmarshalColumnarDeltaLog(badMagic); err != ErrTTDCorrupt {
		t.Fatalf("bad magic err=%v", err)
	}
	badVer := append([]byte(nil), raw...)
	badVer[4] = 99
	if _, err := UnmarshalColumnarDeltaLog(badVer); err != ErrTTDCorrupt {
		t.Fatalf("bad version err=%v", err)
	}
	if _, err := UnmarshalColumnarDeltaLog(raw[:len(raw)-1]); err != ErrTTDCorrupt {
		t.Fatalf("truncated err=%v", err)
	}
	trailing := append(append([]byte(nil), raw...), 0xaa)
	if _, err := UnmarshalColumnarDeltaLog(trailing); err != ErrTTDCorrupt {
		t.Fatalf("trailing err=%v", err)
	}
	for i := range 64 {
		flipped := append([]byte(nil), raw...)
		pos := (i * 17) % len(flipped)
		flipped[pos] ^= 1 << uint(i%8)
		if _, err := UnmarshalColumnarDeltaLog(flipped); err != ErrTTDCorrupt {
			t.Fatalf("bit flip at %d accepted", pos)
		}
	}
}

func (c ColumnarDeltaCell) BitsAsInt64() int64 {
	if c.Kind == DeltaCellInt64 {
		return int64(c.Bits)
	}
	return 0
}

func TestColumnarDeltaLogSpaceEfficiencyAndZeroAllocsAndRace(t *testing.T) {
	const numCols = 16
	const numRows = 4096
	log, err := NewColumnarDeltaLog(numCols, numRows)
	if err != nil {
		t.Fatal(err)
	}
	oldRow := make([]ColumnarDeltaCell, numCols)
	newRow := make([]ColumnarDeltaCell, numCols)
	for c := range numCols {
		oldRow[c] = DeltaInt64Cell(1000 + int64(c))
		newRow[c] = oldRow[c]
	}
	// Record 1,000 single-column small updates (val += 1).
	for i := range 1000 {
		newRow[3] = DeltaInt64Cell(oldRow[3].BitsAsInt64() + 1)
		if err := log.RecordUpdate(uint32(i%numRows), uint64(i+1), 1<<3, oldRow, newRow); err != nil {
			t.Fatal(err)
		}
		oldRow[3] = newRow[3]
	}
	st := log.Stats()
	// Payload alone is 3 bytes/updated-column (ctrl + mask + 1 XOR byte)!
	payloadBPC := float64(st.DataBytes) / float64(st.ChangedCols)
	t.Logf("TTD1 stats: updates=%d changedCols=%d data=%dB (%.2f B/col) total=%dB (%.2f B/col) vs fullRow=%dB",
		st.Updates, st.ChangedCols, st.DataBytes, payloadBPC, st.TotalBytes, st.BytesPerUpdatedCol, numCols*16)
	if payloadBPC > 6.0 {
		t.Fatalf("expected compact XOR delta payload <= 6 B/col, got %.2f", payloadBPC)
	}

	// Zero-alloc warm gates.
	dst := make([]ColumnarDeltaCell, numCols)
	baseCol := make([]ColumnarDeltaCell, numRows)
	scanDst := make([]ColumnarDeltaCell, numRows)
	if a := testing.AllocsPerRun(100, func() {
		if _, err := log.ReadRowAtTx(42, 0, newRow, true, dst); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("ReadRowAtTx allocs/run = %.2f, want 0", a)
	}
	if a := testing.AllocsPerRun(100, func() {
		if _, err := log.ReadColumnAtTx(42, 3, 0, newRow[3]); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("ReadColumnAtTx allocs/run = %.2f, want 0", a)
	}
	if a := testing.AllocsPerRun(50, func() {
		if err := log.ScanColumnAtTx(3, 950, baseCol, scanDst); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("ScanColumnAtTx allocs/run = %.2f, want 0", a)
	}

	// Concurrent writer + readers (-race).
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		o := append([]ColumnarDeltaCell(nil), oldRow...)
		n := append([]ColumnarDeltaCell(nil), newRow...)
		for i := range 200 {
			n[5] = DeltaInt64Cell(o[5].BitsAsInt64() + 1)
			_ = log.RecordUpdate(uint32(i%64), uint64(2000+i), 1<<5, o, n)
			o[5] = n[5]
		}
	}()
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rdst := make([]ColumnarDeltaCell, numCols)
			for i := range 200 {
				_, _ = log.ReadRowAtTx(uint32(i%64), uint64(500+i), newRow, true, rdst)
				_, _ = log.ReadColumnAtTx(uint32(i%64), 5, uint64(500+i), newRow[5])
			}
		}()
	}
	wg.Wait()
}

func BenchmarkColumnarDeltaLog(b *testing.B) {
	const (
		numCols = 16
		numRows = 100_000
	)
	log, err := NewColumnarDeltaLog(numCols, numRows)
	if err != nil {
		b.Fatal(err)
	}
	oldRow := make([]ColumnarDeltaCell, numCols)
	newRow := make([]ColumnarDeltaCell, numCols)
	for c := range numCols {
		oldRow[c] = DeltaInt64Cell(100000 + int64(c))
		newRow[c] = oldRow[c]
	}
	for i := range 1000 {
		newRow[3] = DeltaInt64Cell(oldRow[3].BitsAsInt64() + 1)
		if err := log.RecordUpdate(uint32(i*97), uint64(i+1), 1<<3, oldRow, newRow); err != nil {
			b.Fatal(err)
		}
		oldRow[3] = newRow[3]
	}
	dst := make([]ColumnarDeltaCell, numCols)
	baseCol := make([]ColumnarDeltaCell, numRows)
	scanDst := make([]ColumnarDeltaCell, numRows)

	b.Run("ReadRowAtTx_warm_hot", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, err := log.ReadRowAtTx(97, 0, newRow, true, dst); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("ReadColumnAtTx_skip_untouched", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, err := log.ReadColumnAtTx(97, 7, 0, newRow[7]); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("ScanColumnAtTx_100k_50deltas", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if err := log.ScanColumnAtTx(3, 950, baseCol, scanDst); err != nil {
				b.Fatal(err)
			}
		}
	})
}
