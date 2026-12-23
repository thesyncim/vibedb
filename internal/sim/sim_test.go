package sim

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"testing"
	"time"
)

var simCRCTable = crc32.MakeTable(crc32.Castagnoli)

func TestSimDeterminism(t *testing.T) {
	run := func(seed uint64) ([32]byte, DiskStats, []uint64, []uint64) {
		clk := NewClock(seed, 1_000_000)
		var timerOrder []uint64
		clk.ScheduleAfter(30*time.Millisecond, 3, 1)
		clk.ScheduleAfter(10*time.Millisecond, 1, 1)
		clk.ScheduleAfter(10*time.Millisecond, 2, 1)
		cancelled := clk.ScheduleAfter(20*time.Millisecond, 99, 1)
		clk.Cancel(cancelled)
		clk.Advance(50*time.Millisecond, func(id uint64, _ uint32, _ time.Time) {
			timerOrder = append(timerOrder, id)
		})

		disk := NewDisk(8192)
		buf := make([]byte, 2048)
		for i := range 6 {
			binary.LittleEndian.PutUint64(buf[0:8], clk.RNG().NextUint64())
			if _, err := disk.WriteAt(buf, int64(i*1024)); err != nil {
				t.Fatal(err)
			}
			if i == 2 {
				_ = disk.Fsync()
			}
		}
		stats := disk.Stats()
		rec := disk.CrashAndRecover(seed^0xA5A5, DiskFaultConfig{
			DropProb:    0.25,
			TornProb:    0.50,
			ReorderProb: 0.75,
		})
		_ = rec
		digest := disk.Digest()

		net := NewNet(seed^0x5A5A, 4, NetFaultConfig{
			DropProb:    0.20,
			DupProb:     0.25,
			ReorderProb: 0.50,
			MinDelayNS:  1000,
			MaxDelayNS:  5000,
		})
		var delivered []uint64
		var payload [8]byte
		for i := range 20 {
			binary.LittleEndian.PutUint64(payload[:], uint64(i+1))
			net.Send(uint16(i%4), uint16((i+1)%4), uint32(i), payload[:], clk.NowNS())
		}
		clk.Advance(100*time.Millisecond, nil)
		net.Step(clk.NowNS(), func(_, _ uint16, _ uint32, p []byte) {
			delivered = append(delivered, binary.LittleEndian.Uint64(p))
		})
		return digest, stats, timerOrder, delivered
	}

	d1, s1, t1, n1 := run(0x123456789ABCDEF0)
	d2, s2, t2, n2 := run(0x123456789ABCDEF0)
	if d1 != d2 {
		t.Fatalf("digest mismatch: %x vs %x", d1, d2)
	}
	if s1 != s2 {
		t.Fatalf("disk stats mismatch: %+v vs %+v", s1, s2)
	}
	if !equalU64(t1, t2) {
		t.Fatalf("timer order mismatch: %v vs %v", t1, t2)
	}
	if !equalU64(t1, []uint64{1, 2, 3}) {
		t.Fatalf("unexpected timer order: %v", t1)
	}
	if !equalU64(n1, n2) {
		t.Fatalf("network transcript mismatch: %v vs %v", n1, n2)
	}
}

func TestSimWALCrashPointEnumeration(t *testing.T) {
	// Miniature disk layout:
	//   [0..16): commit slot (magic 'W','C','M','T', commitLen uint32, bodyCRC uint32, hdrCRC uint32)
	//   [512..): multi-sector payload (2048 bytes = 4 x 512B sectors)
	const (
		headerSize  = 16
		payloadOff  = 512
		payloadSize = 2048
	)
	encodeHeader := func(n int, bodyCRC uint32) []byte {
		var h [headerSize]byte
		copy(h[0:4], "WCMT")
		binary.LittleEndian.PutUint32(h[4:8], uint32(n))
		binary.LittleEndian.PutUint32(h[8:12], bodyCRC)
		binary.LittleEndian.PutUint32(h[12:16], crc32.Checksum(h[0:12], simCRCTable))
		return h[:]
	}
	recoverWAL := func(img []byte) (int, []byte, error) {
		if len(img) < headerSize {
			return 0, nil, nil
		}
		if string(img[0:4]) != "WCMT" {
			return 0, nil, errors.New("bad magic")
		}
		if crc32.Checksum(img[0:12], simCRCTable) != binary.LittleEndian.Uint32(img[12:16]) {
			return 0, nil, errors.New("bad header crc")
		}
		n := int(binary.LittleEndian.Uint32(img[4:8]))
		if n == 0 {
			return 0, nil, nil
		}
		wantCRC := binary.LittleEndian.Uint32(img[8:12])
		if len(img) < payloadOff+n {
			return n, nil, errors.New("committed payload truncated")
		}
		body := img[payloadOff : payloadOff+n]
		if crc32.Checksum(body, simCRCTable) != wantCRC {
			return n, nil, errors.New("committed payload corrupt")
		}
		return n, body, nil
	}

	payload := bytes.Repeat([]byte{0x5A, 0xA5, 0x3C, 0xC3}, payloadSize/4)
	bodyCRC := crc32.Checksum(payload, simCRCTable)

	// 1. Buggy WAL: writes header commit BEFORE fsyncing payload.
	buggy := NewDisk(4096)
	_, _ = buggy.WriteAt(encodeHeader(0, 0), 0)
	_ = buggy.Fsync()
	_, _ = buggy.WriteAt(payload, payloadOff)
	_, _ = buggy.WriteAt(encodeHeader(payloadSize, bodyCRC), 0)
	caughtBug := false
	_ = buggy.EnumerateCrashPoints(func(label string, idx int, img []byte) error {
		n, body, err := recoverWAL(img)
		if err != nil {
			caughtBug = true
			return err
		}
		if n > 0 && !bytes.Equal(body, payload) {
			caughtBug = true
			return errors.New("committed mismatch")
		}
		return nil
	})
	if !caughtBug {
		t.Fatal("expected EnumerateCrashPoints to catch missing-fsync WAL bug")
	}

	// 2. Proper fsynced WAL: payload fsynced BEFORE header commit write.
	good := NewDisk(4096)
	_, _ = good.WriteAt(encodeHeader(0, 0), 0)
	_ = good.Fsync()
	_, _ = good.WriteAt(payload, payloadOff)
	// Crash enumeration during phase 1 (only payload buffered, header still commits 0).
	err := good.EnumerateCrashPoints(func(label string, idx int, img []byte) error {
		n, _, rerr := recoverWAL(img)
		if rerr != nil {
			t.Fatalf("phase 1 %s@%d failed recovery: %v", label, idx, rerr)
		}
		if n != 0 {
			t.Fatalf("phase 1 %s@%d unexpectedly committed len=%d", label, idx, n)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = good.Fsync()
	// Phase 2: write header commit and enumerate crash points (must see either 0 or valid full payload).
	_, _ = good.WriteAt(encodeHeader(payloadSize, bodyCRC), 0)
	err = good.EnumerateCrashPoints(func(label string, idx int, img []byte) error {
		n, body, rerr := recoverWAL(img)
		if rerr != nil {
			t.Fatalf("phase 2 %s@%d failed recovery: %v", label, idx, rerr)
		}
		if n != 0 && !bytes.Equal(body, payload) {
			t.Fatalf("phase 2 %s@%d committed wrong payload", label, idx)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = good.Fsync()
	n, body, rerr := recoverWAL(good.CrashAtWrite(0))
	if rerr != nil || n != payloadSize || !bytes.Equal(body, payload) {
		t.Fatalf("post-fsync recovery failed: n=%d err=%v", n, rerr)
	}
}

func TestSimDiskFaultsAndCounters(t *testing.T) {
	d := NewDisk(4096)
	data := bytes.Repeat([]byte{0x7F}, 2048)
	if _, err := d.WriteAt(data, 0); err != nil {
		t.Fatal(err)
	}
	if err := d.Fsync(); err != nil {
		t.Fatal(err)
	}
	durableDigest := d.DurableDigest()
	if err := d.PunchHole(512, 512); err != nil {
		t.Fatal(err)
	}
	var sector [512]byte
	if _, err := d.ReadAt(sector[:], 512); err != nil {
		t.Fatal(err)
	}
	for i, b := range sector {
		if b != 0 {
			t.Fatalf("PunchHole byte %d = %#x, want 0", i, b)
		}
	}
	if err := d.Truncate(1024); err != nil {
		t.Fatal(err)
	}
	if d.Size() != 1024 {
		t.Fatalf("Size=%d, want 1024", d.Size())
	}
	if _, err := d.ReadAt(sector[:], 1024); !errors.Is(err, io.EOF) {
		t.Fatalf("ReadAt past EOF err=%v, want io.EOF", err)
	}
	// Dropping both unsynced hole-punch and truncate restores durable image.
	d.CrashAndRecover(1, DiskFaultConfig{DropProb: 1.0, DropTruncateProb: 1.0})
	if d.Digest() != durableDigest {
		t.Fatalf("expected recovery to durable digest after dropping all unsynced ops")
	}
	st := d.Stats()
	if st.Fsyncs != 1 || st.Truncates != 1 || st.HolePunches != 1 {
		t.Fatalf("unexpected stats: %+v", st)
	}
	if wa := st.WriteAmp(1024); wa != 2.0 {
		t.Fatalf("WriteAmp = %.2f, want 2.00", wa)
	}
	// Multi-sector torn modes affect exact 512B boundaries.
	d2 := NewDisk(4096)
	pat := make([]byte, 2048)
	for s := range 4 {
		for i := range 512 {
			pat[s*512+i] = byte(s + 1)
		}
	}
	_, _ = d2.WriteAt(pat, 0)
	odd := d2.CrashAtWriteTorn(0, 0, TornOddSectors)
	if odd[0] != 0 || odd[512] != 2 || odd[1024] != 0 || odd[1536] != 4 {
		t.Fatalf("unexpected odd-sector tear bytes: %d %d %d %d", odd[0], odd[512], odd[1024], odd[1536])
	}
	suf := d2.CrashAtWriteTorn(0, 1, TornSuffix)
	if suf[0] != 0 || suf[1536] != 4 {
		t.Fatalf("unexpected suffix tear bytes: %d %d", suf[0], suf[1536])
	}
}

func TestSimNetPartitionsDropDupReorder(t *testing.T) {
	// Asymmetric partition: 0 -> 1 blocked, 1 -> 0 allowed.
	n := NewNet(42, 3, NetFaultConfig{MinDelayNS: 10, MaxDelayNS: 10})
	n.Partition(0, 1)
	if n.Send(0, 1, 1, []byte("blocked"), 0) {
		t.Fatal("expected asymmetric partition 0->1 to block Send")
	}
	if !n.Send(1, 0, 2, []byte("allowed"), 0) {
		t.Fatal("expected reverse path 1->0 to remain open")
	}
	var got []string
	n.Step(20, func(_, _ uint16, _ uint32, p []byte) {
		got = append(got, string(p))
	})
	if len(got) != 1 || got[0] != "allowed" {
		t.Fatalf("unexpected asymmetric deliveries: %v", got)
	}
	// Symmetric heal restores 0 -> 1.
	n.HealSymmetric(0, 1)
	if !n.Send(0, 1, 3, []byte("healed"), 20) {
		t.Fatal("expected healed link 0->1 to deliver")
	}
	n.Step(40, func(_, _ uint16, _ uint32, p []byte) {
		got = append(got, string(p))
	})
	if len(got) != 2 || got[1] != "healed" {
		t.Fatalf("unexpected healed deliveries: %v", got)
	}

	// Drop + dup + reorder fault injection counters.
	faulty := NewNet(99, 3, NetFaultConfig{
		DropProb:    0.30,
		DupProb:     0.50,
		ReorderProb: 0.70,
		MinDelayNS:  10,
		MaxDelayNS:  100,
	})
	for i := range 200 {
		faulty.Send(0, 1, uint32(i), []byte{byte(i)}, int64(i))
	}
	faulty.Step(10_000, nil)
	st := faulty.Stats()
	if st.Dropped == 0 || st.Duplicated == 0 || st.Reordered == 0 || st.Delivered == 0 {
		t.Fatalf("expected all fault modes to trigger: %+v", st)
	}
}

func TestSimTLPAndNoRECOracles(t *testing.T) {
	rows := []OptInt{
		{Val: 1, Valid: true},
		{Val: 5, Valid: true},
		{Val: 10, Valid: true},
		{Valid: false}, // SQL NULL
	}
	threshold := OptInt{Val: 5, Valid: true}
	pred := func(r OptInt) TriBool {
		return TriNot(TriLtInt(r, threshold))
	}
	// Exact SQL 3VL evaluator passes TLP.
	evalCorrect := func(branch TriBool) []int {
		var out []int
		for i, r := range rows {
			if pred(r) == branch {
				out = append(out, i)
			}
		}
		return out
	}
	if err := CheckTLPInt(rows, pred, evalCorrect); err != nil {
		t.Fatalf("valid 3VL evaluator failed TLP: %v", err)
	}
	// Buggy 2VL evaluator drops NULLs from NOT (val < 5) -> TLP must catch it.
	evalBuggy := func(branch TriBool) []int {
		var out []int
		for i, r := range rows {
			v := pred(r)
			if v == TriNull {
				v = TriFalse
			}
			if v == branch {
				out = append(out, i)
			}
		}
		return out
	}
	if err := CheckTLPInt(rows, pred, evalBuggy); err == nil {
		t.Fatal("expected TLP oracle to catch 2VL NULL misclassification")
	}

	// NoREC oracle passes when counts match and fails on mismatch.
	if err := CheckNoREC(2, func() int { return len(evalCorrect(TriTrue)) }); err != nil {
		t.Fatalf("NoREC unexpected error: %v", err)
	}
	if err := CheckNoREC(3, func() int { return len(evalCorrect(TriTrue)) }); err == nil {
		t.Fatal("expected NoREC oracle to catch extra NULL row treated as true")
	}
}

func TestSimModelChecker(t *testing.T) {
	mc := NewModelChecker()
	engine := map[uint64]uint64{1: 10, 2: 20, 3: 30}
	for k, v := range engine {
		mc.Put(k, v)
	}
	mc.Put(4, 40)
	mc.Delete(4)
	if err := mc.Verify(mc.Digest(), nil); err != nil {
		t.Fatalf("expected matching digest: %v", err)
	}
	// Mutate engine value -> Verify pinpoints exact divergent key.
	engine[2] = 999
	var bad [32]byte
	err := mc.Verify(bad, func(fn func(k, v uint64)) {
		for k, v := range engine {
			fn(k, v)
		}
	})
	if err == nil || !bytes.Contains([]byte(err.Error()), []byte("key=2")) {
		t.Fatalf("expected Verify to pinpoint key=2, got: %v", err)
	}
}

func TestSimZeroAllocsWarm(t *testing.T) {
	clk := NewClock(1, 0)
	clkAllocs := testing.AllocsPerRun(200, func() {
		clk.Advance(time.Millisecond, nil)
	})
	if clkAllocs != 0 {
		t.Fatalf("Clock.Advance allocs/run = %.2f, want 0", clkAllocs)
	}

	disk := NewDisk(4096)
	wbuf := make([]byte, 256)
	rbuf := make([]byte, 256)
	writeAllocs := testing.AllocsPerRun(200, func() {
		if _, err := disk.WriteAt(wbuf, 0); err != nil {
			t.Fatal(err)
		}
		if _, err := disk.ReadAt(rbuf, 0); err != nil {
			t.Fatal(err)
		}
		if err := disk.Fsync(); err != nil {
			t.Fatal(err)
		}
	})
	if writeAllocs != 0 {
		t.Fatalf("Disk WriteAt/ReadAt/Fsync allocs/run = %.2f, want 0", writeAllocs)
	}

	net := NewNet(1, 2, NetFaultConfig{MinDelayNS: 1, MaxDelayNS: 1})
	msg := []byte("ping")
	netAllocs := testing.AllocsPerRun(200, func() {
		net.Send(0, 1, 1, msg, 0)
		net.Step(10, nil)
	})
	if netAllocs != 0 {
		t.Fatalf("Net Send/Step allocs/run = %.2f, want 0", netAllocs)
	}
}

func equalU64(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
