package durable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"math/rand"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/memlife"
)

func makeTestLeaf(seed uint64, size int) []byte {
	buf := make([]byte, size)
	x := seed ^ 0x9e3779b97f4a7c15
	for i := 0; i+8 <= size; i += 8 {
		x = mixU64(x + uint64(i))
		binary.LittleEndian.PutUint64(buf[i:i+8], x)
	}
	for i := (size / 8) * 8; i < size; i++ {
		buf[i] = byte(seed + uint64(i))
	}
	return buf
}

func resignManifest(t *testing.T, buf []byte) []byte {
	t.Helper()
	out := append([]byte(nil), buf...)
	crc := crc32.Checksum(out[:len(out)-vcduCRCLen], cowCRCTable)
	binary.LittleEndian.PutUint32(out[len(out)-vcduCRCLen:], crc)
	return out
}

func TestCowBranchBasicCRUDAndForkIsolation(t *testing.T) {
	s := NewCowBranchStore()
	if err := s.CreateBranch(1); err != nil {
		t.Fatalf("CreateBranch(1): %v", err)
	}
	if err := s.CreateBranch(1); !errors.Is(err, ErrCowBranchExists) {
		t.Fatalf("duplicate branch err = %v, want ErrCowBranchExists", err)
	}
	if err := s.CreateBranch(0); !errors.Is(err, ErrCowInvalid) {
		t.Fatalf("zero branch err = %v, want ErrCowInvalid", err)
	}

	keys := []uint64{0, 1, 15, 16, 255, 1 << 20, 1 << 40, math.MaxUint64}
	for i, k := range keys {
		data := makeTestLeaf(uint64(i+1), 128)
		if i == 0 {
			data = nil // verify zero-length leaf payload
		}
		if _, deduped, err := s.PutLeaf(1, k, data); err != nil || deduped {
			t.Fatalf("PutLeaf(1, %d): deduped=%v err=%v", k, deduped, err)
		}
	}

	if err := s.ForkBranch(1, 2); err != nil {
		t.Fatalf("ForkBranch(1, 2): %v", err)
	}
	// Mutate branch 2 and delete a key; branch 1 must stay untouched.
	newVal := makeTestLeaf(999, 256)
	if _, _, err := s.PutLeaf(2, 16, newVal); err != nil {
		t.Fatalf("PutLeaf(2, 16): %v", err)
	}
	if ok, err := s.DeleteLeaf(2, math.MaxUint64); err != nil || !ok {
		t.Fatalf("DeleteLeaf(2, MaxUint64): ok=%v err=%v", ok, err)
	}
	if ok, err := s.DeleteLeaf(2, math.MaxUint64); err != nil || ok {
		t.Fatalf("second DeleteLeaf(2, MaxUint64): ok=%v err=%v", ok, err)
	}

	var dst []byte
	for i, k := range keys {
		got, found, err := s.GetLeafInto(1, k, dst)
		if err != nil || !found {
			t.Fatalf("branch 1 leaf %d: found=%v err=%v", k, found, err)
		}
		want := makeTestLeaf(uint64(i+1), 128)
		if i == 0 {
			want = nil
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("branch 1 leaf %d mismatch", k)
		}
		dst = got
	}

	got, found, err := s.GetLeafInto(2, 16, dst)
	if err != nil || !found || !bytes.Equal(got, newVal) {
		t.Fatalf("branch 2 leaf 16 mismatch: found=%v err=%v", found, err)
	}
	if _, found, err := s.GetLeafInto(2, math.MaxUint64, dst); err != nil || found {
		t.Fatalf("branch 2 MaxUint64 should be deleted: found=%v err=%v", found, err)
	}

	diff, err := s.DiffBranchesInto(1, 2, nil)
	if err != nil {
		t.Fatalf("DiffBranchesInto(1, 2): %v", err)
	}
	if len(diff) != 2 || diff[0].LeafID != 16 || diff[0].Kind != DiffModified ||
		diff[1].LeafID != math.MaxUint64 || diff[1].Kind != DiffRemoved {
		t.Fatalf("unexpected diff: %+v", diff)
	}
}

func TestCowBranchDedupAndRatio(t *testing.T) {
	const (
		leavesPerBranch = 64
		leafSize        = 4096
		clones          = 100
	)
	s := NewCowBranchStore()
	if err := s.CreateBranch(1); err != nil {
		t.Fatal(err)
	}
	for i := uint64(0); i < leavesPerBranch; i++ {
		if _, _, err := s.PutLeaf(1, i, makeTestLeaf(i+1000, leafSize)); err != nil {
			t.Fatal(err)
		}
	}
	// Create 100 forked clones plus 1 independent branch with identical content.
	for b := uint64(2); b <= clones+1; b++ {
		if err := s.ForkBranch(1, b); err != nil {
			t.Fatalf("ForkBranch(%d): %v", b, err)
		}
	}
	if err := s.CreateBranch(999); err != nil {
		t.Fatal(err)
	}
	for i := uint64(0); i < leavesPerBranch; i++ {
		_, deduped, err := s.PutLeaf(999, i+1000, makeTestLeaf(i+1000, leafSize))
		if err != nil || !deduped {
			t.Fatalf("cross-branch PutLeaf(%d): deduped=%v err=%v", i, deduped, err)
		}
	}

	st := s.Stats()
	if st.LiveLeaves != leavesPerBranch {
		t.Fatalf("LiveLeaves = %d, want %d", st.LiveLeaves, leavesPerBranch)
	}
	if st.UniquePayloadBytes != leavesPerBranch*leafSize {
		t.Fatalf("UniquePayloadBytes = %d, want %d", st.UniquePayloadBytes, leavesPerBranch*leafSize)
	}
	if st.DedupRatio() < 100.0 {
		t.Fatalf("DedupRatio = %.2f, want >= 100.0", st.DedupRatio())
	}
	if st.DedupHits != leavesPerBranch {
		t.Fatalf("DedupHits = %d, want %d", st.DedupHits, leavesPerBranch)
	}

	// Verify Save + OpenCowBranchStore preserves exact dedup ratio and data.
	path := filepath.Join(t.TempDir(), "store.vcdu")
	if err := s.Save(path); err != nil {
		t.Fatalf("Save: %v", err)
	}
	reloaded, err := OpenCowBranchStore(path)
	if err != nil {
		t.Fatalf("OpenCowBranchStore: %v", err)
	}
	rst := reloaded.Stats()
	if rst.LiveLeaves != st.LiveLeaves || rst.Branches != st.Branches ||
		rst.UniquePayloadBytes != st.UniquePayloadBytes || rst.LogicalPayloadBytes != st.LogicalPayloadBytes {
		t.Fatalf("reloaded stats %+v != original %+v", rst, st)
	}
}

func TestCowBranchInlineRefcountReclamation(t *testing.T) {
	beforeG := runtime.NumGoroutine()
	s := NewCowBranchStore()
	if err := s.CreateBranch(1); err != nil {
		t.Fatal(err)
	}
	for i := uint64(0); i < 64; i++ {
		if _, _, err := s.PutLeaf(1, i, makeTestLeaf(i+7, 512)); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.ForkBranch(1, 2); err != nil {
		t.Fatal(err)
	}
	// Overwrite every leaf on branch 2 with unique content.
	for i := uint64(0); i < 64; i++ {
		if _, _, err := s.PutLeaf(2, i, makeTestLeaf(i+5000, 512)); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.DropBranch(1); err != nil {
		t.Fatal(err)
	}
	if st := s.Stats(); st.LiveLeaves != 64 || st.ReclaimedLeaves != 64 {
		t.Fatalf("after dropping branch 1: %+v", st)
	}
	if err := s.DropBranch(2); err != nil {
		t.Fatal(err)
	}
	st := s.Stats()
	if st.Branches != 0 || st.LiveLeaves != 0 || st.LiveNodes != 0 ||
		st.LogicalLeaves != 0 || st.UniquePayloadBytes != 0 || st.LogicalPayloadBytes != 0 ||
		st.ArenaBytes != 0 || s.dedupLen != 0 || s.branchLen != 0 {
		t.Fatalf("expected full inline reclamation, got %+v dedupLen=%d branchLen=%d", st, s.dedupLen, s.branchLen)
	}
	if afterG := runtime.NumGoroutine(); afterG != beforeG {
		t.Fatalf("goroutine count changed: before=%d after=%d (background goroutines forbidden)", beforeG, afterG)
	}
}

func TestCowBranchSharedRootDeleteAndGrow(t *testing.T) {
	s := NewCowBranchStore()
	if err := s.CreateBranch(1); err != nil {
		t.Fatal(err)
	}
	p0 := makeTestLeaf(10, 64)
	if _, _, err := s.PutLeaf(1, 0, p0); err != nil {
		t.Fatal(err)
	}
	if err := s.ForkBranch(1, 2); err != nil {
		t.Fatal(err)
	}
	// Grow child root height far above parent shift, then delete shared leaf 0.
	pFar := makeTestLeaf(20, 64)
	farKey := uint64(1 << 24)
	if _, _, err := s.PutLeaf(2, farKey, pFar); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.DeleteLeaf(2, 0); err != nil || !ok {
		t.Fatalf("DeleteLeaf(2, 0): ok=%v err=%v", ok, err)
	}
	// Parent must still hold leaf 0.
	got, found, err := s.GetLeafInto(1, 0, nil)
	if err != nil || !found || !bytes.Equal(got, p0) {
		t.Fatalf("parent leaf 0 lost: found=%v err=%v", found, err)
	}
	// Both directions of DiffBranchesInto across differing root shifts.
	d12, err := s.DiffBranchesInto(1, 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(d12) != 2 || d12[0].LeafID != 0 || d12[0].Kind != DiffRemoved ||
		d12[1].LeafID != farKey || d12[1].Kind != DiffAdded {
		t.Fatalf("unexpected diff 1->2: %+v", d12)
	}
	d21, err := s.DiffBranchesInto(2, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(d21) != 2 || d21[0].LeafID != 0 || d21[0].Kind != DiffAdded ||
		d21[1].LeafID != farKey || d21[1].Kind != DiffRemoved {
		t.Fatalf("unexpected diff 2->1: %+v", d21)
	}
}

func TestCowBranchRandomizedOracle(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	s := NewCowBranchStore()
	oracle := make(map[uint64]map[uint64][]byte)

	payloadPool := make([][]byte, 24)
	for i := range payloadPool {
		sz := 16 + (i%5)*37
		if i == 0 {
			sz = 0
		}
		payloadPool[i] = makeTestLeaf(uint64(i+100), sz)
	}

	nextBranch := uint64(1)
	active := make([]uint64, 0, 16)
	create := func() {
		id := nextBranch
		nextBranch++
		if err := s.CreateBranch(id); err != nil {
			t.Fatal(err)
		}
		oracle[id] = make(map[uint64][]byte)
		active = append(active, id)
	}
	create()

	var getBuf []byte
	var diffBuf []BranchDiffEntry
	for step := 0; step < 2000; step++ {
		op := rng.Intn(100)
		switch {
		case op < 10 && len(active) < 12:
			parent := active[rng.Intn(len(active))]
			child := nextBranch
			nextBranch++
			if err := s.ForkBranch(parent, child); err != nil {
				t.Fatalf("step %d ForkBranch: %v", step, err)
			}
			cp := make(map[uint64][]byte, len(oracle[parent]))
			for k, v := range oracle[parent] {
				cp[k] = v
			}
			oracle[child] = cp
			active = append(active, child)
		case op < 15 && len(active) > 1:
			idx := rng.Intn(len(active))
			id := active[idx]
			if err := s.DropBranch(id); err != nil {
				t.Fatalf("step %d DropBranch: %v", step, err)
			}
			delete(oracle, id)
			active = append(active[:idx], active[idx+1:]...)
		case op < 65:
			id := active[rng.Intn(len(active))]
			key := uint64(rng.Intn(64))
			if rng.Intn(10) == 0 {
				key = uint64(rng.Intn(4)) << 20
			}
			p := payloadPool[rng.Intn(len(payloadPool))]
			if _, _, err := s.PutLeaf(id, key, p); err != nil {
				t.Fatalf("step %d PutLeaf: %v", step, err)
			}
			oracle[id][key] = p
		case op < 85:
			id := active[rng.Intn(len(active))]
			key := uint64(rng.Intn(64))
			_, wantOk := oracle[id][key]
			gotOk, err := s.DeleteLeaf(id, key)
			if err != nil || gotOk != wantOk {
				t.Fatalf("step %d DeleteLeaf(%d, %d): got=(%v,%v) want=%v", step, id, key, gotOk, err, wantOk)
			}
			delete(oracle[id], key)
		default:
			a := active[rng.Intn(len(active))]
			b := active[rng.Intn(len(active))]
			gotDiff, err := s.DiffBranchesInto(a, b, diffBuf)
			if err != nil {
				t.Fatalf("step %d DiffBranchesInto: %v", step, err)
			}
			diffBuf = gotDiff
			var wantIDs []uint64
			for k := range oracle[a] {
				wantIDs = append(wantIDs, k)
			}
			for k := range oracle[b] {
				if _, ok := oracle[a][k]; !ok {
					wantIDs = append(wantIDs, k)
				}
			}
			sort.Slice(wantIDs, func(i, j int) bool { return wantIDs[i] < wantIDs[j] })
			var wantDiff []BranchDiffEntry
			for _, k := range wantIDs {
				va, oka := oracle[a][k]
				vb, okb := oracle[b][k]
				switch {
				case !oka && okb:
					wantDiff = append(wantDiff, BranchDiffEntry{LeafID: k, NewDigest: HashLeafContent(vb), Kind: DiffAdded})
				case oka && !okb:
					wantDiff = append(wantDiff, BranchDiffEntry{LeafID: k, OldDigest: HashLeafContent(va), Kind: DiffRemoved})
				case !bytes.Equal(va, vb):
					wantDiff = append(wantDiff, BranchDiffEntry{LeafID: k, OldDigest: HashLeafContent(va), NewDigest: HashLeafContent(vb), Kind: DiffModified})
				}
			}
			if len(gotDiff) != len(wantDiff) {
				t.Fatalf("step %d diff len=%d want=%d", step, len(gotDiff), len(wantDiff))
			}
			for i := range gotDiff {
				if gotDiff[i] != wantDiff[i] {
					t.Fatalf("step %d diff[%d]=%+v want=%+v", step, i, gotDiff[i], wantDiff[i])
				}
			}
		}
	}

	// Verify manifest round-trip and every branch/leaf against oracle.
	raw, err := s.MarshalManifestInto(nil)
	if err != nil {
		t.Fatalf("MarshalManifestInto: %v", err)
	}
	reloaded, err := UnmarshalCowBranchStore(raw)
	if err != nil {
		t.Fatalf("UnmarshalCowBranchStore: %v", err)
	}
	for _, id := range active {
		lc, err := reloaded.BranchLeafCount(id)
		if err != nil || lc != uint64(len(oracle[id])) {
			t.Fatalf("reloaded branch %d count=%d want=%d err=%v", id, lc, len(oracle[id]), err)
		}
		for k, want := range oracle[id] {
			got, found, err := reloaded.GetLeafInto(id, k, getBuf)
			if err != nil || !found || !bytes.Equal(got, want) {
				t.Fatalf("reloaded branch %d leaf %d mismatch: found=%v err=%v", id, k, found, err)
			}
			getBuf = got
		}
	}

	// Drop all remaining branches and confirm zero leaked leaves/nodes/arena bytes.
	for _, id := range active {
		if err := s.DropBranch(id); err != nil {
			t.Fatal(err)
		}
	}
	st := s.Stats()
	if st.Branches != 0 || st.LiveLeaves != 0 || st.LiveNodes != 0 || st.UniquePayloadBytes != 0 ||
		st.LogicalLeaves != 0 || st.LogicalPayloadBytes != 0 || st.ArenaBytes != 0 || s.dedupLen != 0 {
		t.Fatalf("leak detected after dropping all branches: %+v dedupLen=%d", st, s.dedupLen)
	}
}

func TestCowBranchManifestFailClosed(t *testing.T) {
	s := NewCowBranchStore()
	if err := s.CreateBranch(1); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.PutLeaf(1, 0, makeTestLeaf(1, 64)); err != nil {
		t.Fatal(err)
	}
	if err := s.ForkBranch(1, 2); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.PutLeaf(2, 1, makeTestLeaf(2, 64)); err != nil {
		t.Fatal(err)
	}
	base, err := s.MarshalManifestInto(nil)
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		data []byte
		want error
	}{
		{"truncated", base[:12], ErrCowCorrupt},
		{"bad_magic", func() []byte { b := append([]byte(nil), base...); b[0] = 'X'; return b }(), ErrCowBadMagic},
		{"bad_version", func() []byte {
			b := append([]byte(nil), base...)
			binary.LittleEndian.PutUint16(b[4:6], 2)
			return resignManifest(t, b)
		}(), ErrCowCorrupt},
		{"bad_flags", func() []byte {
			b := append([]byte(nil), base...)
			binary.LittleEndian.PutUint16(b[6:8], 1)
			return resignManifest(t, b)
		}(), ErrCowCorrupt},
		{"bad_total", func() []byte {
			b := append([]byte(nil), base...)
			binary.LittleEndian.PutUint64(b[20:28], uint64(len(b)+1))
			return resignManifest(t, b)
		}(), ErrCowCorrupt},
		{"flipped_crc", func() []byte { b := append([]byte(nil), base...); b[len(b)-1] ^= 0x01; return b }(), ErrCowBadCRC},
		{"flipped_payload", func() []byte { b := append([]byte(nil), base...); b[len(b)-10] ^= 0x80; return b }(), ErrCowBadCRC},
		{"bad_leaf_digest", func() []byte { b := append([]byte(nil), base...); b[vcduHdrLen] ^= 0x01; return resignManifest(t, b) }(), ErrCowCorrupt},
		{"bad_leaf_crc", func() []byte {
			b := append([]byte(nil), base...)
			b[vcduHdrLen+28] ^= 0x01
			return resignManifest(t, b)
		}(), ErrCowBadCRC},
		{"bad_node_reserved", func() []byte {
			b := append([]byte(nil), base...)
			off := vcduHdrLen + 2*vcduLeafRecLen + 67
			b[off] = 1
			return resignManifest(t, b)
		}(), ErrCowCorrupt},
		{"bad_node_child_oob", func() []byte {
			b := append([]byte(nil), base...)
			off := vcduHdrLen + 2*vcduLeafRecLen + 8
			binary.LittleEndian.PutUint32(b[off:off+4], 99)
			return resignManifest(t, b)
		}(), ErrCowCorrupt},
		{"bad_branch_leafcount", func() []byte {
			b := append([]byte(nil), base...)
			off := vcduHdrLen + 2*vcduLeafRecLen + 2*vcduNodeRecLen + 16
			binary.LittleEndian.PutUint64(b[off:off+8], 99)
			return resignManifest(t, b)
		}(), ErrCowCorrupt},
		{"bad_branch_reserved", func() []byte {
			b := append([]byte(nil), base...)
			off := vcduHdrLen + 2*vcduLeafRecLen + 2*vcduNodeRecLen + 13
			b[off] = 1
			return resignManifest(t, b)
		}(), ErrCowCorrupt},
		{"duplicate_branch_id", func() []byte {
			b := append([]byte(nil), base...)
			off := vcduHdrLen + 2*vcduLeafRecLen + 2*vcduNodeRecLen + vcduBrRecLen
			binary.LittleEndian.PutUint64(b[off:off+8], 1)
			return resignManifest(t, b)
		}(), ErrCowCorrupt},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := UnmarshalCowBranchStore(tc.data)
			if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestCowBranchWarmZeroAllocs(t *testing.T) {
	s := NewCowBranchStore()
	if err := s.CreateBranch(1); err != nil {
		t.Fatal(err)
	}
	payload := makeTestLeaf(1, 256)
	for i := uint64(0); i < 64; i++ {
		if _, _, err := s.PutLeaf(1, i, makeTestLeaf(i+1, 256)); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.ForkBranch(1, 2); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.PutLeaf(2, 7, makeTestLeaf(999, 256)); err != nil {
		t.Fatal(err)
	}

	if a := alloctest.PerRun(1000, func() { _ = HashLeafContent(payload) }); a != 0 {
		t.Fatalf("HashLeafContent allocs = %.2f, want 0", a)
	}

	getBuf := make([]byte, 256)
	if a := alloctest.PerRun(1000, func() {
		var found bool
		var err error
		getBuf, found, err = s.GetLeafInto(1, 17, getBuf)
		if err != nil || !found {
			t.Fatalf("GetLeafInto: found=%v err=%v", found, err)
		}
	}); a != 0 {
		t.Fatalf("GetLeafInto allocs = %.2f, want 0", a)
	}

	if a := alloctest.PerRun(1000, func() {
		if err := s.ForkBranch(1, 3); err != nil {
			t.Fatalf("ForkBranch: %v", err)
		}
		if err := s.DropBranch(3); err != nil {
			t.Fatalf("DropBranch: %v", err)
		}
	}); a != 0 {
		t.Fatalf("ForkBranch+DropBranch allocs = %.2f, want 0", a)
	}

	diffBuf := make([]BranchDiffEntry, 0, 16)
	if a := alloctest.PerRun(1000, func() {
		var err error
		diffBuf, err = s.DiffBranchesInto(1, 2, diffBuf)
		if err != nil || len(diffBuf) != 1 {
			t.Fatalf("DiffBranchesInto: len=%d err=%v", len(diffBuf), err)
		}
	}); a != 0 {
		t.Fatalf("DiffBranchesInto allocs = %.2f, want 0", a)
	}
}

func TestCowBranchConcurrentRace(t *testing.T) {
	s := NewCowBranchStore()
	if err := s.CreateBranch(1); err != nil {
		t.Fatal(err)
	}
	for i := uint64(0); i < 64; i++ {
		if _, _, err := s.PutLeaf(1, i, makeTestLeaf(i+1, 128)); err != nil {
			t.Fatal(err)
		}
	}

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			bid := uint64(100 + gid)
			getBuf := make([]byte, 128)
			diffBuf := make([]BranchDiffEntry, 0, 16)
			for i := 0; i < 64; i++ {
				if err := s.ForkBranch(1, bid); err != nil {
					t.Errorf("ForkBranch(%d): %v", bid, err)
					return
				}
				if _, _, err := s.PutLeaf(bid, uint64(i), makeTestLeaf(uint64(gid*1000+i), 128)); err != nil {
					t.Errorf("PutLeaf: %v", err)
					return
				}
				if _, found, err := s.GetLeafInto(bid, uint64(i), getBuf); err != nil || !found {
					t.Errorf("GetLeafInto: found=%v err=%v", found, err)
					return
				}
				var err error
				diffBuf, err = s.DiffBranchesInto(1, bid, diffBuf)
				if err != nil || len(diffBuf) != 1 {
					t.Errorf("DiffBranchesInto: len=%d err=%v", len(diffBuf), err)
					return
				}
				_, _ = s.DeleteLeaf(bid, uint64(i))
				_ = s.Stats()
				if err := s.DropBranch(bid); err != nil {
					t.Errorf("DropBranch(%d): %v", bid, err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	if st := s.Stats(); st.Branches != 1 || st.LiveLeaves != 64 {
		t.Fatalf("unexpected post-race stats: %+v", st)
	}
}

func BenchmarkCowForkBranch(b *testing.B) {
	s := NewCowBranchStore()
	if err := s.CreateBranch(1); err != nil {
		b.Fatal(err)
	}
	for i := uint64(0); i < 4096; i++ {
		if _, _, err := s.PutLeaf(1, i, makeTestLeaf(i+1, 256)); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := s.ForkBranch(1, 2); err != nil {
			b.Fatal(err)
		}
		if err := s.DropBranch(2); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCowGetLeafInto(b *testing.B) {
	s := NewCowBranchStore()
	if err := s.CreateBranch(1); err != nil {
		b.Fatal(err)
	}
	for i := uint64(0); i < 4096; i++ {
		if _, _, err := s.PutLeaf(1, i, makeTestLeaf(i+1, 256)); err != nil {
			b.Fatal(err)
		}
	}
	dst := make([]byte, 256)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		dst, _, err = s.GetLeafInto(1, uint64(i)&4095, dst)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCowDiffBranches(b *testing.B) {
	s := NewCowBranchStore()
	if err := s.CreateBranch(1); err != nil {
		b.Fatal(err)
	}
	for i := uint64(0); i < 4096; i++ {
		if _, _, err := s.PutLeaf(1, i, makeTestLeaf(i+1, 256)); err != nil {
			b.Fatal(err)
		}
	}
	if err := s.ForkBranch(1, 2); err != nil {
		b.Fatal(err)
	}
	for _, k := range []uint64{10, 500, 2048, 4095} {
		if _, _, err := s.PutLeaf(2, k, makeTestLeaf(k+99999, 256)); err != nil {
			b.Fatal(err)
		}
	}
	dst := make([]BranchDiffEntry, 0, 16)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		dst, err = s.DiffBranchesInto(1, 2, dst)
		if err != nil || len(dst) != 4 {
			b.Fatalf("len=%d err=%v", len(dst), err)
		}
	}
}

func TestCowBranchMemLifecycleAndClose(t *testing.T) {
	disable := memlife.EnableDebugTracking()
	defer disable()
	before := memlife.Snapshot()

	s := NewCowBranchStore()
	if err := s.CreateBranch(1); err != nil {
		t.Fatal(err)
	}
	for i := uint64(0); i < 16; i++ {
		if _, _, err := s.PutLeaf(1, i, makeTestLeaf(i+1, 256)); err != nil {
			t.Fatal(err)
		}
	}
	if got := memlife.LiveBytes(memlife.TagCowBranch); got < before.Tags[memlife.TagCowBranch].LiveBytes+16*256 {
		t.Fatalf("TagCowBranch liveBytes = %d, expected at least +%d", got, 16*256)
	}

	raw, err := s.MarshalManifestInto(nil)
	if err != nil {
		_ = s.Close()
		t.Fatal(err)
	}
	reopened, err := UnmarshalCowBranchStore(raw)
	if err != nil {
		_ = s.Close()
		t.Fatal(err)
	}
	if got := memlife.LiveBytes(memlife.TagCowBranch); got <= before.Tags[memlife.TagCowBranch].LiveBytes+uint64(cap(s.payload)) {
		_ = reopened.Close()
		_ = s.Close()
		t.Fatalf("UnmarshalCowBranchStore did not account payload in TagCowBranch (live=%d)", got)
	}
	if err := reopened.Close(); err != nil {
		_ = s.Close()
		t.Fatal(err)
	}
	if err := reopened.Close(); err != nil {
		_ = s.Close()
		t.Fatal(err)
	}
	if err := reopened.CreateBranch(2); !errors.Is(err, ErrClosed) {
		_ = s.Close()
		t.Fatalf("CreateBranch after Close = %v, want ErrClosed", err)
	}
	if _, err := reopened.MarshalManifestInto(nil); !errors.Is(err, ErrClosed) {
		_ = s.Close()
		t.Fatalf("MarshalManifestInto after Close = %v, want ErrClosed", err)
	}

	// Corrupt manifest after payload allocation must unwind and release tracking.
	bad := append([]byte(nil), raw...)
	bad[vcduHdrLen+16] ^= 0xff // corrupt leaf dataOff after payload alloc, before CRC check
	bad = resignManifest(t, bad)
	if leaked, err := UnmarshalCowBranchStore(bad); err == nil {
		_ = leaked.Close()
		_ = s.Close()
		t.Fatal("corrupt manifest succeeded unexpectedly")
	}

	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	memlife.AssertDeltaZero(t, before, memlife.TagCowBranch)
}
