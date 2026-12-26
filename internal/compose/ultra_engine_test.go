package compose

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/delta"
	"github.com/thesyncim/vibedb/internal/sim"
)

func makeFormulaFixture(rows int) (Config, [][]uint64) {
	// 4 correlated integer columns ideal for FRL1 formula synthesis + IPM1 bit-packing:
	//   col0: subtotal (16-bit)
	//   col1: tax = subtotal / 10 (16-bit)
	//   col2: total = subtotal + tax (16-bit)
	//   col3: status/tenant (8-bit)
	cfg := Config{
		Rows:        rows,
		ColWidths:   []uint8{16, 16, 16, 8},
		CacheBytes:  64 << 10,
		WALCapBytes: 1 << 20,
		WELCapacity: max(rows, 128),
	}
	cols := make([][]uint64, 4)
	for c := range 4 {
		cols[c] = make([]uint64, rows)
	}
	for r := range rows {
		sub := uint64(100 + (r*17)%10000)
		tax := sub / 10
		tot := sub + tax
		cols[0][r] = sub
		cols[1][r] = tax
		cols[2][r] = tot
		cols[3][r] = uint64(r % 16)
	}
	return cfg, cols
}

func TestUltraComposeEndToEndSIAndZeroBloat(t *testing.T) {
	const rows = 8192
	cfg, cols := makeFormulaFixture(rows)
	disk := sim.NewDisk(4 << 20)
	eng, err := NewUltraEngine(cfg, cols, disk)
	if err != nil {
		t.Fatal(err)
	}
	st0 := eng.Stats(disk)
	if st0.MVCC.HeaderBytes > 64 {
		t.Fatalf("clean MVB1 header unexpectedly large: %d B", st0.MVCC.HeaderBytes)
	}
	t.Logf("init: leaf=%d B | MVB1 hdr=%d B | BFF1=%.2f b/key",
		st0.LeafBytes, st0.MVCC.HeaderBytes, st0.BFFBitsPerKey)

	// Record snapshot 1 logical sum & row 42 value.
	snap1TS := eng.commitTS
	sum1, cnt1 := eng.ScanSumAt(snap1TS)
	v42Old, vis42Old := eng.GetAt(42, snap1TS)
	if !vis42Old || v42Old != cols[0][42] || cnt1 != rows {
		t.Fatalf("snap1 initial mismatch: row42=(%d,%v) cnt=%d", v42Old, vis42Old, cnt1)
	}

	// Non-existent keys must short-circuit via BFF1.
	for k := uint64(rows + 100); k < uint64(rows+1100); k++ {
		if _, vis := eng.GetAt(k, snap1TS); vis {
			t.Fatalf("unexpected hit for non-existent key %d", k)
		}
	}
	if eng.Stats(disk).FilterMisses < 950 {
		t.Fatalf("expected BFF1 to short-circuit >=95%% of misses, got %d/1000", eng.Stats(disk).FilterMisses)
	}

	// 1. No-op ORM update must emit 0 dirty entries (WEL1 elision).
	same := []uint64{cols[0][10], cols[1][10], cols[2][10], cols[3][10]}
	out, err := eng.Update(10, same)
	if err != nil || out != delta.ElisionNoOp {
		t.Fatalf("expected ElisionNoOp, got (%v, %v)", out, err)
	}

	// 2. Repeated hot-key collapse on row 42 (5 updates collapsed into 1 net entry).
	for i := uint64(1); i <= 5; i++ {
		sub := 500 + i*100
		upd := []uint64{sub, sub / 10, sub + sub/10, 7}
		o, err := eng.Update(42, upd)
		if err != nil {
			t.Fatal(err)
		}
		if i == 1 && o != delta.ElisionRecorded {
			t.Fatalf("first hot update outcome=%v want Recorded", o)
		}
		if i > 1 && o != delta.ElisionCollapsed {
			t.Fatalf("repeat hot update %d outcome=%v want Collapsed", i, o)
		}
	}

	// 3. Delete row 77 and verify concurrent snapshot isolation parity.
	if err := eng.Delete(77); err != nil {
		t.Fatal(err)
	}
	snap2TS := eng.commitTS

	// Older snapshot (snap1TS) MUST still see row 42 old value and row 77 alive!
	if v, vis := eng.GetAt(42, snap1TS); !vis || v != v42Old {
		t.Fatalf("SI violated at snap1 row42: got (%d,%v) want (%d,true)", v, vis, v42Old)
	}
	if _, vis := eng.GetAt(77, snap1TS); !vis {
		t.Fatal("SI violated at snap1 row77: deleted row invisible to older snapshot")
	}
	// Newer snapshot (snap2TS) MUST see row 42 updated (1000) and row 77 deleted!
	if v, vis := eng.GetAt(42, snap2TS); !vis || v != 1000 {
		t.Fatalf("SI violated at snap2 row42: got (%d,%v) want (1000,true)", v, vis)
	}
	if _, vis := eng.GetAt(77, snap2TS); vis {
		t.Fatal("SI violated at snap2 row77: deleted row still visible")
	}
	sum2, cnt2 := eng.ScanSumAt(snap2TS)
	wantSum2 := sum1 - v42Old + 1000 - cols[0][77]
	if sum2 != wantSum2 || cnt2 != rows-1 {
		t.Fatalf("ScanSumAt snap2 mismatch: got (%d,%d) want (%d,%d)", sum2, cnt2, wantSum2, rows-1)
	}

	// 4. Heavy update churn + Flush + inline AdvanceHorizon must yield 0.000% bloat!
	for r := 0; r < 2000; r++ {
		sub := uint64(200 + (r*23)%9000)
		if _, err := eng.Update(r, []uint64{sub, sub / 10, sub + sub/10, uint64(r % 16)}); err != nil {
			t.Fatal(err)
		}
	}
	fst, err := eng.Flush(disk)
	if err != nil {
		t.Fatal(err)
	}
	reclaimed, _ := eng.AdvanceHorizon(eng.commitTS)
	if reclaimed == 0 {
		t.Fatal("expected AdvanceHorizon to reclaim obsolete MVCC undo slots")
	}
	stAfter := eng.Stats(disk)
	if stAfter.BloatPct != 0.0 {
		t.Fatalf("expected 0.000%% IPM1 bloat after churn, got %.4f%%", stAfter.BloatPct)
	}
	t.Logf("flush: dirty=%d | WEL=%d B | CWL=%d B (raw=%d B) | IPM1 bloat=%.3f%% | MVCC reclaimed=%d",
		fst.DirtyRows, fst.WELBytes, fst.CWLBytes, fst.RawWALBytes, stAfter.BloatPct, reclaimed)

	// 5. Cold formula archive (FRL1) lossless round-trip!
	rawArch, archB, meta, err := eng.ArchiveCold()
	if err != nil {
		t.Fatalf("ArchiveCold: %v", err)
	}
	ratio := float64(rawArch) / float64(archB)
	t.Logf("FRL1 cold archive: raw=%d B -> archive=%d B (%.2fx) ops=[%s,%s,%s,%s]",
		rawArch, archB, ratio, meta[0].Op, meta[1].Op, meta[2].Op, meta[3].Op)
	if ratio < 2.0 {
		t.Fatalf("expected >=2x FRL1 archive compression, got %.2fx", ratio)
	}
}

func TestUltraCompose50kTornSectorCrashes(t *testing.T) {
	const rows = 1024
	const totalCrashes = 50_000
	cfg, cols := makeFormulaFixture(rows)
	disk := sim.NewDisk(1 << 20)
	eng, err := NewUltraEngine(cfg, cols, disk)
	if err != nil {
		t.Fatal(err)
	}

	// Build a committed prefix set of valid logical SHA-256 digests:
	// gen 1 (initial) and gen 2 (after batch updates flushed).
	validDigests := make(map[[32]byte]struct{})
	validDigests[eng.LogicalSHA256()] = struct{}{}

	// Keep a disk snapshot right after gen 1 so we can replay torn writes across
	// gen 2's checkpoint + WAL writes deterministically 50,000 times!
	baseImg := make([]byte, disk.Size())
	_, _ = disk.ReadAt(baseImg, 0)

	for r := 0; r < 64; r++ {
		sub := uint64(300 + r*31)
		if _, err := eng.Update(r, []uint64{sub, sub / 10, sub + sub/10, uint64(r % 16)}); err != nil {
			t.Fatal(err)
		}
	}
	// Stage gen 2 WAL+checkpoint into a fresh disk copy WITHOUT losing baseImg's pending writes.
	crashDisk := sim.NewDisk(1 << 20)
	crashDisk.LoadDurable(baseImg)
	if _, err := eng.Flush(crashDisk); err != nil {
		t.Fatal(err)
	}
	// Snapshot the exact committed gen 2 digest.
	validDigests[eng.LogicalSHA256()] = struct{}{}

	// Also produce a WAL-only pending mutation batch (gen 3 state) to test torn CWL1 frames.
	for r := 64; r < 128; r++ {
		sub := uint64(900 + r*19)
		if _, err := eng.Update(r, []uint64{sub, sub / 10, sub + sub/10, uint64(r % 16)}); err != nil {
			t.Fatal(err)
		}
	}
	gen3Digest := eng.LogicalSHA256()
	validDigests[gen3Digest] = struct{}{}

	// Capture durable gen 2 image so we can inject randomized torn 512B-sector
	// writes to EITHER superblock slot OR bank bytes OR trailing CWL1 WAL frames.
	gen2Img := make([]byte, crashDisk.Size())
	_, _ = crashDisk.ReadAt(gen2Img, 0)

	// Precompute a valid CWL1 frame for gen 3.
	if _, err := eng.AppendWALOnly(crashDisk); err != nil {
		t.Fatal(err)
	}
	gen3Img := make([]byte, crashDisk.Size())
	_, _ = crashDisk.ReadAt(gen3Img, 0)
	walStart := int(eng.walOff)
	walFrame := gen3Img[walStart:]

	// Verify clean recovery of gen 2 and gen 3.
	recClean := sim.NewDisk(len(gen3Img))
	recClean.LoadDurable(gen3Img)
	gotEng, err := RecoverUltraEngine(cfg, recClean)
	if err != nil {
		t.Fatalf("clean recovery failed: %v", err)
	}
	if gotEng.LogicalSHA256() != gen3Digest {
		t.Fatalf("clean recovery with intact CWL1 WAL did not match gen 3 digest: gen=%d ts=%d wantTS=%d",
			gotEng.generation, gotEng.commitTS, eng.commitTS)
	}

	// Execute all 50,000 torn 512B-sector crash-and-recover trials!
	testDisk := sim.NewDisk(len(gen3Img))
	faultCfg := sim.DiskFaultConfig{
		DropProb:    0.25,
		TornProb:    0.65,
		ReorderProb: 0.40,
	}
	var gen2Recovered, gen3Recovered int
	for trial := range totalCrashes {
		testDisk.LoadDurable(gen2Img)
		// Write pending CWL1 frame AND flip-corrupt/write superblock slot 0 (inactive during gen 2).
		_, _ = testDisk.WriteAt(walFrame, int64(walStart))
		if trial&1 == 0 {
			// Inject a competing partial/torn inactive superblock sector write (slot 0).
			var tornSB [ultraSuperSize]byte
			copy(tornSB[:], gen2Img[ultraSuperSlot1:ultraSuperSlot1+ultraSuperSize])
			tornSB[8]++ // bump generation without updating CRC (simulates torn header sector!)
			_, _ = testDisk.WriteAt(tornSB[:], ultraSuperSlot0)
		}
		testDisk.CrashAndRecover(uint64(trial+1), faultCfg)

		rec, err := RecoverUltraEngine(cfg, testDisk)
		if err != nil {
			t.Fatalf("trial %d: RecoverUltraEngine failed: %v", trial, err)
		}
		dig := rec.LogicalSHA256()
		if _, ok := validDigests[dig]; !ok {
			t.Fatalf("trial %d: recovered CORRUPT state digest %x!", trial, dig)
		}
		if dig == gen3Digest {
			gen3Recovered++
		} else {
			gen2Recovered++
		}
	}
	t.Logf("50,000 torn 512B-sector crashes verified: 0 corrupt | gen2=%d | gen3(WAL)=%d",
		gen2Recovered, gen3Recovered)
}

func TestUltraComposeZeroAllocsWarm(t *testing.T) {
	const rows = 4096
	cfg, cols := makeFormulaFixture(rows)
	disk := sim.NewDisk(2 << 20)
	eng, err := NewUltraEngine(cfg, cols, disk)
	if err != nil {
		t.Fatal(err)
	}
	after := []uint64{1234, 123, 1357, 5}
	var scanDst []uint32
	var pageDst = make([]byte, ultraPageSize)

	for _, tc := range []struct {
		name string
		fn   func()
	}{
		{"GetAt_hit", func() { _, _ = eng.GetAt(100, eng.commitTS) }},
		{"GetAt_miss_BFF1", func() { _, _ = eng.GetAt(rows+500, eng.commitTS) }},
		{"ReadPageInto_CPC1", func() { pageDst, _, _ = eng.ReadPageInto(pageDst[:0], 0, disk) }},
		{"Update_in_place", func() {
			after[0] = 1234 + (after[0] & 1) ^ 1
			after[1] = after[0] / 10
			after[2] = after[0] + after[1]
			_, _ = eng.Update(100, after)
			_, _ = eng.AdvanceHorizon(eng.commitTS)
		}},
		{"ScanBetweenInto_MBS1", func() { scanDst, _ = eng.ScanBetweenInto(500, 1000, scanDst[:0]) }},
		{"ScanSumAt_MVB1", func() { _, _ = eng.ScanSumAt(eng.commitTS) }},
		{"Flush_warm", func() {
			after[0] = 2000 + (after[0] & 1) ^ 1
			after[1] = after[0] / 10
			after[2] = after[0] + after[1]
			_, _ = eng.Update(100, after)
			if _, err := eng.Flush(disk); err != nil {
				panic(err)
			}
			_, _ = eng.AdvanceHorizon(eng.commitTS)
		}},
	} {
		for range 3 {
			tc.fn()
		}
		if allocs := testing.AllocsPerRun(50, tc.fn); allocs != 0 {
			t.Fatalf("%s warm allocs = %.2f, want 0.00", tc.name, allocs)
		}
	}
}

func TestRecoverUltraEngineRejectsCorruptBankBounds(t *testing.T) {
	cfg, cols := makeFormulaFixture(256)
	disk := sim.NewDisk(1 << 20)
	eng, err := NewUltraEngine(cfg, cols, disk)
	if err != nil {
		t.Fatal(err)
	}

	var raw [ultraSuperSize]byte
	if _, err := disk.ReadAt(raw[:], ultraSuperSlot1); err != nil {
		t.Fatal(err)
	}
	sb, ok := decodeSuperblock(raw[:])
	if !ok {
		t.Fatal("expected valid gen 1 superblock")
	}

	// 1. Mismatched bankOff for bank 0.
	badOff := sb
	badOff.bankOff = eng.bank1Off
	encodeSuperblock(&raw, badOff)
	badDisk := sim.NewDisk(int(disk.Size()))
	img := make([]byte, disk.Size())
	_, _ = disk.ReadAt(img, 0)
	badDisk.LoadDurable(img)
	_, _ = badDisk.WriteAt(raw[:], ultraSuperSlot1)
	_ = badDisk.Fsync()
	if _, err := RecoverUltraEngine(cfg, badDisk); err != ErrNoValidSuperblock {
		t.Fatalf("bad bankOff err=%v, want ErrNoValidSuperblock", err)
	}

	// 2. Oversized ipmLen exceeding bankCap.
	badLen := sb
	badLen.ipmLen = uint32(eng.bankCap + 512)
	encodeSuperblock(&raw, badLen)
	badDisk.LoadDurable(img)
	_, _ = badDisk.WriteAt(raw[:], ultraSuperSlot1)
	_ = badDisk.Fsync()
	if _, err := RecoverUltraEngine(cfg, badDisk); err != ErrNoValidSuperblock {
		t.Fatalf("oversized ipmLen err=%v, want ErrNoValidSuperblock", err)
	}

	// 3. Valid superblock whose stored IPM1 leaf has fewer rows than cfg.Rows.
	wrongCfg := cfg
	wrongCfg.Rows = 128
	if _, err := loadBankFromDisk(wrongCfg, disk, sb); err != ErrNoValidSuperblock {
		t.Fatalf("mismatched IPM1 leaf dimensions err=%v, want ErrNoValidSuperblock", err)
	}
}

func TestUltraComposeWarmFlushWELBytesNonNegative(t *testing.T) {
	const rows = 256
	cfg, cols := makeFormulaFixture(rows)
	disk := sim.NewDisk(1 << 20)
	eng, err := NewUltraEngine(cfg, cols, disk)
	if err != nil {
		t.Fatal(err)
	}
	// First flush: large dirty batch grows welBuf.
	for r := range 64 {
		sub := uint64(500 + r*13)
		if _, err := eng.Update(r, []uint64{sub, sub / 10, sub + sub/10, 1}); err != nil {
			t.Fatal(err)
		}
	}
	st1, err := eng.Flush(disk)
	if err != nil {
		t.Fatal(err)
	}
	// Second warm flush: single dirty row yields smaller welBuf than st1.WELBytes.
	if _, err := eng.Update(0, []uint64{999, 99, 1098, 2}); err != nil {
		t.Fatal(err)
	}
	st2, err := eng.Flush(disk)
	if err != nil {
		t.Fatal(err)
	}
	if st2.WELBytes <= 0 || st2.WELBytes >= st1.WELBytes {
		t.Fatalf("expected 0 < st2.WELBytes (%d) < st1.WELBytes (%d)", st2.WELBytes, st1.WELBytes)
	}
}
