package durable

import (
	"bytes"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/pkg/storeio"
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
						if got := col.state.Load().root.PrimaryRoot.Kind; got != storeio.PagePrimaryLeaf && got != storeio.PagePrimaryCatalog {
							col.Close()
							t.Fatalf("after delete PrimaryRoot.Kind=%v, want PagePrimaryLeaf or PagePrimaryCatalog", got)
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
			if got := col.state.Load().root.PrimaryRoot.Kind; got != storeio.PagePrimaryLeaf && got != storeio.PagePrimaryCatalog {
				snap.Close()
				col.Close()
				t.Fatalf("post-delete PrimaryRoot.Kind=%v, want PagePrimaryLeaf or PagePrimaryCatalog", got)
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
