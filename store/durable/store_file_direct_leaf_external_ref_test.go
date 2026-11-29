package durable

import (
	"bytes"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func directLeafExternalDoc(i, inlineLimit int) []byte {
	pad := strings.Repeat("x", inlineLimit+64)
	return []byte(fmt.Sprintf(`{"blob":"%s","id":%d}`, pad, i))
}

func directLeafInlineDoc(i int) []byte {
	return []byte(fmt.Sprintf(`{"id":%d}`, i))
}

func TestDirectLeafExternalRefDeleteAndChurn(t *testing.T) {
	modes := []struct {
		name       string
		durability DurabilityMode
		canBatch   bool
	}{
		{name: "sync", durability: DurabilitySync, canBatch: true},
		{name: "async_visible", durability: DurabilityAsyncVisible, canBatch: false},
		{name: "buffered_visible", durability: DurabilityBufferedVisible, canBatch: true},
	}

	type seedSpec struct {
		name           string
		inlineCount    int
		externalCount  int
		batch          bool
		wantDirectLeaf bool
	}

	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			seedKinds := []seedSpec{
				// 200 small inline + 57 external-ref = 257 rows (> CommonPrimaryLeafWideSlots)
				// while staying under DirectPrimaryLeafMaxBytes (8 KiB), so the store
				// remains a direct leaf until Delete triggers split+promotion.
				{name: "direct_put_257", inlineCount: 200, externalCount: 57, batch: false, wantDirectLeaf: true},
				// 257 external-ref rows exceed 8 KiB on row 257, exercising a >256-row routed leaf.
				{name: "routed_put_257", inlineCount: 0, externalCount: storeio.CommonPrimaryLeafWideSlots + 1, batch: false, wantDirectLeaf: false},
			}
			if mode.canBatch {
				seedKinds = append(seedKinds,
					seedSpec{name: "direct_batch_260", inlineCount: 200, externalCount: 60, batch: true, wantDirectLeaf: true},
					seedSpec{name: "batch_500", inlineCount: 0, externalCount: 500, batch: true, wantDirectLeaf: false},
				)
			}

			for _, sk := range seedKinds {
				t.Run(sk.name, func(t *testing.T) {
					path := filepath.Join(t.TempDir(), "direct-extref.vdb")
					f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
					if err != nil {
						t.Fatal(err)
					}
					defer f.Close()

					opts := Options{
						Durability:       mode.durability,
						InlineValueBytes: 256,
						MaxDocumentBytes: 4096,
					}
					col, err := Create(f, opts)
					if err != nil {
						t.Fatalf("Create: %v", err)
					}

					total := sk.inlineCount + sk.externalCount
					expected := make(map[string][]byte, total)
					type kv struct {
						k string
						v []byte
					}
					seed := make([]kv, 0, total)
					for i := range sk.inlineCount {
						seed = append(seed, kv{
							k: fmt.Sprintf("i%03d", i),
							v: directLeafInlineDoc(i),
						})
					}
					for i := range sk.externalCount {
						seed = append(seed, kv{
							k: fmt.Sprintf("e%03d", i),
							v: directLeafExternalDoc(i, opts.InlineValueBytes),
						})
					}

					if sk.batch {
						const chunk = 32
						for start := 0; start < len(seed); start += chunk {
							end := min(start+chunk, len(seed))
							if err := col.Update(func(batch *WriteBatch) error {
								for _, item := range seed[start:end] {
									if err := batch.Put([]byte(item.k), item.v); err != nil {
										return err
									}
									expected[item.k] = item.v
								}
								return nil
							}); err != nil {
								col.Close()
								t.Fatalf("seed Update[%d:%d]: %v", start, end, err)
							}
						}
					} else {
						for idx, item := range seed {
							if _, err := col.Put([]byte(item.k), item.v); err != nil {
								col.Close()
								t.Fatalf("seed Put(%d/%s): %v", idx, item.k, err)
							}
							expected[item.k] = item.v
						}
					}
					if err := col.Flush(); err != nil {
						col.Close()
						t.Fatalf("Flush after seed: %v", err)
					}
					if sk.wantDirectLeaf {
						if got := col.state.Load().root.PrimaryRoot.Kind; got != storeio.PagePrimaryLeaf {
							col.Close()
							t.Fatalf("seeded %d rows has PrimaryRoot.Kind=%v, want PagePrimaryLeaf", total, got)
						}
					}

					// Delete external-ref keys first: must never fail with
					// ErrCommonPrimaryLeafFull / ErrPrimaryLeafSplitRequired.
					for i := 0; i < sk.externalCount; i += 2 {
						k := fmt.Sprintf("e%03d", i)
						deleted, err := col.Delete([]byte(k))
						if err != nil {
							col.Close()
							t.Fatalf("Delete(%s): %v", k, err)
						}
						if !deleted {
							col.Close()
							t.Fatalf("Delete(%s): got deleted=false, want true", k)
						}
						delete(expected, k)
					}
					if sk.wantDirectLeaf {
						if got := col.state.Load().root.PrimaryRoot.Kind; got != storeio.PagePrimaryCatalog {
							col.Close()
							t.Fatalf("after split-on-delete PrimaryRoot.Kind=%v, want PagePrimaryCatalog", got)
						}
					}

					// Mixed Put (both external-ref and inline) + Delete churn.
					for i := 0; i < 40; i++ {
						k := fmt.Sprintf("churn-%04d", i)
						var v []byte
						if i%2 == 0 {
							v = directLeafExternalDoc(total+i, opts.InlineValueBytes)
						} else {
							v = []byte(fmt.Sprintf(`{"id":%d,"inline":true}`, total+i))
						}
						if _, err := col.Put([]byte(k), v); err != nil {
							col.Close()
							t.Fatalf("Put(%s): %v", k, err)
						}
						expected[k] = v
					}
					for i := 0; i < 20; i++ {
						k := fmt.Sprintf("churn-%04d", i)
						deleted, err := col.Delete([]byte(k))
						if err != nil {
							col.Close()
							t.Fatalf("Delete(%s): %v", k, err)
						}
						if !deleted {
							col.Close()
							t.Fatalf("Delete(%s): got deleted=false, want true", k)
						}
						delete(expected, k)
					}

					// Overwrite remaining external-ref values.
					for i := 1; i < min(40, sk.externalCount); i += 2 {
						k := fmt.Sprintf("e%03d", i)
						v := directLeafExternalDoc(10000+i, opts.InlineValueBytes)
						if _, err := col.Put([]byte(k), v); err != nil {
							col.Close()
							t.Fatalf("Put overwrite(%s): %v", k, err)
						}
						expected[k] = v
					}

					if err := col.Close(); err != nil {
						t.Fatalf("Close: %v", err)
					}
					if report, err := Verify(f); err != nil || !report.OK() {
						t.Fatalf("Verify: err=%v findings=%+v", err, report.Findings)
					}

					col2, err := Open(f, opts)
					if err != nil {
						t.Fatalf("Open: %v", err)
					}
					defer col2.Close()

					if col2.Len() != uint64(len(expected)) {
						t.Fatalf("reopened Len = %d, want %d", col2.Len(), len(expected))
					}
					snap, err := col2.Snapshot()
					if err != nil {
						t.Fatalf("Snapshot: %v", err)
					}
					defer snap.Close()
					var buf []byte
					for k, want := range expected {
						var ok bool
						buf, ok, err = snap.AppendRaw(buf[:0], []byte(k))
						if err != nil {
							t.Fatalf("AppendRaw(%s): %v", k, err)
						}
						if !ok {
							t.Fatalf("reopened missing key %s", k)
						}
						if !bytes.Equal(buf, want) {
							t.Fatalf("reopened key %s value mismatch", k)
						}
					}
				})
			}
		})
	}
}

func runDirectLeafDeletePromotionFaultPass(
	t *testing.T,
	opts Options,
	fc *faultController,
	plan storeio.FaultPlan,
) (
	image []byte,
	windowLo int,
	windowHi int,
	records []storeio.FaultCommitRecord,
	preState map[string]string,
	postState map[string]string,
	faulted bool,
) {
	t.Helper()
	prev := storeCommitterFactory
	storeCommitterFactory = fc.factory()
	defer func() { storeCommitterFactory = prev }()

	fc.plan = plan
	fc.device = nil

	path := filepath.Join(t.TempDir(), "direct-delete-promote.vdb")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	col, err := Create(f, opts)
	if err != nil {
		_ = f.Close()
		t.Fatalf("Create: %v", err)
	}
	dev := fc.device
	if dev == nil {
		_ = col.Close()
		_ = f.Close()
		t.Fatal("fault device was not installed")
	}

	const (
		inlineCount   = 200
		externalCount = 57
	)
	preState = make(map[string]string, inlineCount+externalCount)
	for i := range inlineCount {
		k := fmt.Sprintf("i%03d", i)
		v := directLeafInlineDoc(i)
		if _, err := col.Put([]byte(k), v); err != nil {
			_ = col.Close()
			_ = f.Close()
			t.Fatalf("seed inline Put(%s): %v", k, err)
		}
		preState[k] = string(v)
	}
	for i := range externalCount {
		k := fmt.Sprintf("e%03d", i)
		v := directLeafExternalDoc(i, opts.InlineValueBytes)
		if _, err := col.Put([]byte(k), v); err != nil {
			_ = col.Close()
			_ = f.Close()
			t.Fatalf("seed external Put(%s): %v", k, err)
		}
		preState[k] = string(v)
	}
	if err := col.Flush(); err != nil {
		_ = col.Close()
		_ = f.Close()
		t.Fatalf("Flush after seed: %v", err)
	}
	if got := col.state.Load().root.PrimaryRoot.Kind; got != storeio.PagePrimaryLeaf {
		_ = col.Close()
		_ = f.Close()
		t.Fatalf("seeded PrimaryRoot.Kind=%v, want PagePrimaryLeaf", got)
	}

	windowLo = len(dev.Records())
	if _, err := col.Delete([]byte("e000")); err != nil {
		if dev.Faulted() {
			faulted = true
		} else {
			_ = col.Close()
			_ = f.Close()
			t.Fatalf("Delete(e000) failed without fault: %v", err)
		}
	}
	if !faulted {
		if err := col.Flush(); err != nil {
			if dev.Faulted() {
				faulted = true
			} else {
				_ = col.Close()
				_ = f.Close()
				t.Fatalf("Flush after Delete(e000) failed without fault: %v", err)
			}
		}
	}
	if !faulted {
		if got := col.state.Load().root.PrimaryRoot.Kind; got != storeio.PagePrimaryCatalog {
			_ = col.Close()
			_ = f.Close()
			t.Fatalf("post-delete PrimaryRoot.Kind=%v, want PagePrimaryCatalog", got)
		}
		windowHi = len(dev.Records())
		records = dev.Records()
		postState = make(map[string]string, len(preState)-1)
		maps.Copy(postState, preState)
		delete(postState, "e000")
	}

	_ = col.Close()
	_ = f.Close()
	image, err = os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return image, windowLo, windowHi, records, preState, postState, faulted
}

// TestDirectLeafExternalRefDeletePromotionCrashMatrix tears every device write
// point during the direct-leaf -> PagePrimaryCatalog split+promotion triggered
// by deleting an external-ref row from a >256-row direct leaf, and verifies
// every torn image passes Verify and recovers to either the pre-delete or
// post-delete state.
func TestDirectLeafExternalRefDeletePromotionCrashMatrix(t *testing.T) {
	opts := Options{
		Backend:          BackendPortable,
		Durability:       DurabilityAsyncVisible,
		InlineValueBytes: 256,
		MaxDocumentBytes: 4096,
		GroupLimit:       1,
		CommitCoalesce:   0,
	}

	fc := &faultController{}
	_, windowLo, windowHi, records, preState, postState, faulted :=
		runDirectLeafDeletePromotionFaultPass(
			t, opts, fc, storeio.FaultPlan{Phase: storeio.FaultNone},
		)
	if faulted {
		t.Fatal("clean probe pass unexpectedly faulted")
	}
	if windowHi <= windowLo {
		t.Fatalf("delete promotion issued no device commits: window=[%d,%d)", windowLo, windowHi)
	}

	legal := []map[string]string{preState, postState}
	phases := []storeio.FaultPhase{
		storeio.FaultAfterDataWrite,
		storeio.FaultAfterBarrier,
		storeio.FaultAfterRootWrite,
		storeio.FaultAfterFinalSync,
		storeio.FaultTornRoot,
	}

	checked := 0
	for ordinal := windowLo; ordinal < windowHi; ordinal++ {
		for _, phase := range phases {
			if phase == storeio.FaultAfterDataWrite {
				for w := 0; ; w++ {
					plan := storeio.FaultPlan{
						Commit:    ordinal,
						Phase:     phase,
						DataIndex: w,
					}
					label := fmt.Sprintf("commit=%d/phase=%d/data=%d", ordinal, phase, w)
					img, _, _, _, _, _, didFault := runDirectLeafDeletePromotionFaultPass(t, opts, fc, plan)
					if !didFault {
						break
					}
					verifyDirectLeafCrashImage(t, opts, img, legal, label)
					checked++
				}
				continue
			}
			plan := storeio.FaultPlan{
				Commit: ordinal,
				Phase:  phase,
			}
			label := fmt.Sprintf("commit=%d/phase=%d", ordinal, phase)
			img, _, _, _, _, _, didFault := runDirectLeafDeletePromotionFaultPass(t, opts, fc, plan)
			if !didFault {
				continue
			}
			verifyDirectLeafCrashImage(t, opts, img, legal, label)
			checked++
		}
	}
	if checked == 0 {
		t.Fatal("no crash points were exercised in the promotion window")
	}
	t.Logf("verified %d torn crash images across promotion window [%d,%d)", checked, windowLo, windowHi)
	_ = records
}

func verifyDirectLeafCrashImage(
	t *testing.T,
	opts Options,
	image []byte,
	legal []map[string]string,
	label string,
) {
	t.Helper()
	outcome := verifyCrashImage(t, opts, image, legal, label)
	path := filepath.Join(t.TempDir(), "verify.vdb")
	if err := os.WriteFile(path, image, 0o600); err != nil {
		t.Fatalf("%s: write image: %v", label, err)
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("%s: open image: %v", label, err)
	}
	defer f.Close()
	report, err := Verify(f)
	if err != nil {
		t.Fatalf("%s: Verify I/O error: %v", label, err)
	}
	if outcome == "recovered" && !report.OK() {
		t.Fatalf("%s: recovered image failed Verify: findings=%+v", label, report.Findings)
	}
}

// TestDirectLeafExternalRefDeleteWithActiveSnapshot verifies that deleting an
// external-ref key from a >256-row direct leaf while an active Snapshot reader
// is open (forcing the transactional delete path even under DurabilitySync and
// DurabilityBufferedVisible) promotes the direct leaf cleanly while preserving
// snapshot isolation and passing Verify on reopen.
func TestDirectLeafExternalRefDeleteWithActiveSnapshot(t *testing.T) {
	modes := []struct {
		name       string
		durability DurabilityMode
	}{
		{name: "sync", durability: DurabilitySync},
		{name: "buffered_visible", durability: DurabilityBufferedVisible},
	}
	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "direct-snap-delete.vdb")
			f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()

			opts := Options{
				Durability:       mode.durability,
				InlineValueBytes: 256,
				MaxDocumentBytes: 4096,
			}
			col, err := Create(f, opts)
			if err != nil {
				t.Fatalf("Create: %v", err)
			}

			const (
				inlineCount   = 200
				externalCount = 57
			)
			preState := make(map[string][]byte, inlineCount+externalCount)
			for i := range inlineCount {
				k := fmt.Sprintf("i%03d", i)
				v := directLeafInlineDoc(i)
				if _, err := col.Put([]byte(k), v); err != nil {
					col.Close()
					t.Fatalf("Put(%s): %v", k, err)
				}
				preState[k] = v
			}
			for i := range externalCount {
				k := fmt.Sprintf("e%03d", i)
				v := directLeafExternalDoc(i, opts.InlineValueBytes)
				if _, err := col.Put([]byte(k), v); err != nil {
					col.Close()
					t.Fatalf("Put(%s): %v", k, err)
				}
				preState[k] = v
			}
			if err := col.Flush(); err != nil {
				col.Close()
				t.Fatalf("Flush: %v", err)
			}
			if got := col.state.Load().root.PrimaryRoot.Kind; got != storeio.PagePrimaryLeaf {
				col.Close()
				t.Fatalf("seeded PrimaryRoot.Kind=%v, want PagePrimaryLeaf", got)
			}

			// Hold an active snapshot across the delete+promotion so deletePrimary
			// takes the transactional fallback path (canonicalPath == false).
			snap, err := col.Snapshot()
			if err != nil {
				col.Close()
				t.Fatalf("Snapshot: %v", err)
			}

			postState := make(map[string][]byte, len(preState))
			maps.Copy(postState, preState)
			for i := 0; i < externalCount; i += 4 {
				k := fmt.Sprintf("e%03d", i)
				deleted, err := col.Delete([]byte(k))
				if err != nil {
					snap.Close()
					col.Close()
					t.Fatalf("Delete(%s) with active snapshot: %v", k, err)
				}
				if !deleted {
					snap.Close()
					col.Close()
					t.Fatalf("Delete(%s): got deleted=false, want true", k)
				}
				delete(postState, k)
			}
			if got := col.state.Load().root.PrimaryRoot.Kind; got != storeio.PagePrimaryCatalog {
				snap.Close()
				col.Close()
				t.Fatalf("post-delete PrimaryRoot.Kind=%v, want PagePrimaryCatalog", got)
			}

			// The held snapshot must still observe the exact pre-delete state.
			var buf []byte
			for k, want := range preState {
				var ok bool
				buf, ok, err = snap.AppendRaw(buf[:0], []byte(k))
				if err != nil {
					snap.Close()
					col.Close()
					t.Fatalf("snap.AppendRaw(%s): %v", k, err)
				}
				if !ok || !bytes.Equal(buf, want) {
					snap.Close()
					col.Close()
					t.Fatalf("snapshot isolation violated for key %s (ok=%v)", k, ok)
				}
			}
			snap.Close()

			if err := col.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if report, err := Verify(f); err != nil || !report.OK() {
				t.Fatalf("Verify: err=%v findings=%+v", err, report.Findings)
			}

			col2, err := Open(f, opts)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer col2.Close()
			if col2.Len() != uint64(len(postState)) {
				t.Fatalf("reopened Len = %d, want %d", col2.Len(), len(postState))
			}
			snap2, err := col2.Snapshot()
			if err != nil {
				t.Fatalf("Snapshot2: %v", err)
			}
			defer snap2.Close()
			for k, want := range postState {
				var ok bool
				buf, ok, err = snap2.AppendRaw(buf[:0], []byte(k))
				if err != nil || !ok || !bytes.Equal(buf, want) {
					t.Fatalf("reopened key %s mismatch: ok=%v err=%v", k, ok, err)
				}
			}
		})
	}
}

// TestDirectLeafExternalRefMultiWaySplitOnDelete deterministically constructs
// a 512-row compact leaf whose 2-way split halves saturate the wide-class
// placement table (splitLeafNeedsMoreParts(rows, 2) == true), forcing
// structuralSplitPrimaryLeaf into its parts >= 3 multi-way split path when an
// external-ref row is deleted.
func TestDirectLeafExternalRefMultiWaySplitOnDelete(t *testing.T) {
	path := filepath.Join(t.TempDir(), "multiway-split-delete.vdb")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	opts := Options{
		Durability:       DurabilitySync,
		InlineValueBytes: 256,
		MaxDocumentBytes: 4096,
	}
	col, err := Create(f, opts)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	// Find a deterministic 276-row keyset for col.storeID whose left half
	// contains 100 keys all hashing into the same two cuckoo groups (0 and 1,
	// 32 normal slots + 64 stash slots = 96 max), guaranteeing
	// splitLeafNeedsMoreParts(rows, 2) == true and forcing parts >= 3.
	const (
		groupCount    = 12 // CommonPrimaryLeafNormalSlots (192) / 16
		collidingNeed = 100
		middleInline  = 160
		rightExternal = 16
		totalRows     = collidingNeed + middleInline + rightExternal
	)
	router := col.primaryRouter.Load()
	chosenKeys := make([]string, 0, totalRows)
	for i := 0; len(chosenKeys) < collidingNeed; i++ {
		k := fmt.Sprintf("a%06d", i)
		route, ok := router.Route([]byte(k))
		if !ok {
			col.Close()
			t.Fatalf("Route(%s) failed", k)
		}
		first := uint8(route.Hash) % groupCount
		second := uint8(route.Hash>>8) % groupCount
		if second == first {
			second = (second + 1) % groupCount
		}
		if first == 0 && second == 1 {
			chosenKeys = append(chosenKeys, k)
		}
	}
	for i := range middleInline {
		chosenKeys = append(chosenKeys, fmt.Sprintf("b%04d", i))
	}
	for i := range rightExternal {
		chosenKeys = append(chosenKeys, fmt.Sprintf("z%04d", i))
	}
	records := make([]storeio.CommonPrimaryLeafRecord, len(chosenKeys))
	for i, k := range chosenKeys {
		records[i] = storeio.CommonPrimaryLeafRecord{Key: []byte(k)}
	}
	if !col.splitLeafNeedsMoreParts(records, 2) {
		col.Close()
		t.Fatal("constructed colliding keyset did not trigger splitLeafNeedsMoreParts(rows, 2)")
	}

	expected := make(map[string][]byte, totalRows)
	// Seed in bounded Update batches, keeping the first <= 256 rows placeable
	// (only 80 colliding keys) and adding the final 20 colliding keys in the
	// last batch so the stripe crosses > 256 rows as a single direct leaf.
	seedOrder := make([]string, 0, totalRows)
	seedOrder = append(seedOrder, chosenKeys[collidingNeed:]...)
	seedOrder = append(seedOrder, chosenKeys[:collidingNeed]...)
	const chunk = 32
	for start := 0; start < len(seedOrder); start += chunk {
		end := min(start+chunk, len(seedOrder))
		if err := col.Update(func(batch *WriteBatch) error {
			for idx, k := range seedOrder[start:end] {
				var v []byte
				if strings.HasPrefix(k, "z") {
					v = directLeafExternalDoc(start+idx, opts.InlineValueBytes)
				} else {
					v = directLeafInlineDoc(start + idx)
				}
				if err := batch.Put([]byte(k), v); err != nil {
					return err
				}
				expected[k] = v
			}
			return nil
		}); err != nil {
			col.Close()
			t.Fatalf("seed Update[%d:%d]: %v", start, end, err)
		}
	}
	if err := col.Flush(); err != nil {
		col.Close()
		t.Fatalf("Flush: %v", err)
	}
	if got := col.primaryRouter.Load().Len(); got != 1 {
		col.Close()
		t.Fatalf("seeded router Len = %d, want 1 single compact stripe", got)
	}

	// Delete one external-ref key: must trigger structuralSplitPrimaryLeaf with
	// parts >= 3 and then succeed.
	delKey := chosenKeys[len(chosenKeys)-1]
	deleted, err := col.Delete([]byte(delKey))
	if err != nil {
		col.Close()
		t.Fatalf("Delete(%s): %v", delKey, err)
	}
	if !deleted {
		col.Close()
		t.Fatalf("Delete(%s): got deleted=false, want true", delKey)
	}
	delete(expected, delKey)

	if got := col.primaryRouter.Load().Len(); got < 3 {
		col.Close()
		t.Fatalf("post-split router Len = %d, want >= 3 (multi-way split)", got)
	}

	if err := col.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if report, err := Verify(f); err != nil || !report.OK() {
		t.Fatalf("Verify: err=%v findings=%+v", err, report.Findings)
	}

	col2, err := Open(f, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer col2.Close()
	if col2.Len() != uint64(len(expected)) {
		t.Fatalf("reopened Len = %d, want %d", col2.Len(), len(expected))
	}
	snap, err := col2.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer snap.Close()
	var buf []byte
	for k, want := range expected {
		var ok bool
		buf, ok, err = snap.AppendRaw(buf[:0], []byte(k))
		if err != nil || !ok || !bytes.Equal(buf, want) {
			t.Fatalf("reopened key %s mismatch: ok=%v err=%v", k, ok, err)
		}
	}
}
