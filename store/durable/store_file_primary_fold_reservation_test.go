package durable

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

// A checkpoint must fit the bytes its waiting rows reserved. The rows here
// replace short, regular values with text that does not compress, which makes
// the leaf of the other rows grow the most.
func TestFoldedLeavesFitTheirReservation(t *testing.T) {
	for _, rows := range []int{200, 3000} {
		for _, textBytes := range []int{4, 60, 700} {
			t.Run(fmt.Sprintf("rows=%d/text=%d", rows, textBytes), func(t *testing.T) {
				r := rand.New(rand.NewSource(int64(rows + textBytes)))
				f, err := os.Create(filepath.Join(t.TempDir(), "x"))
				if err != nil {
					t.Fatal(err)
				}
				defer f.Close()
				c, err := Create(f, Options{Backend: BackendPortable, Durability: DurabilitySync, RecoveryJournal: true,
					MaxDocumentBytes: 64 << 10, MaxBatchDocuments: 700, MaxBatchBytes: 1 << 20, ResidentBytes: 64 << 20})
				if err != nil {
					t.Fatal(err)
				}
				defer c.Close()
				key := func(i int) []byte { return fmt.Appendf(nil, "%08d", i*3) }
				for i := range rows {
					if _, err := c.Put(key(i), fmt.Appendf(nil, `{"n":%d,"s":"same"}`, i)); err != nil {
						t.Fatal(err)
					}
				}
				checked := 0
				for round := range 6 {
					if err := c.Flush(); err != nil {
						t.Fatal(err)
					}
					var written [][]byte
					for range 20 << round {
						k := key(r.Intn(rows))
						if r.Intn(4) == 0 {
							k = fmt.Appendf(nil, "%08d", r.Intn(rows*3))
						}
						if r.Intn(8) == 0 {
							if _, err := c.Delete(k); err != nil {
								t.Fatal(err)
							}
						} else {
							text := make([]byte, r.Intn(textBytes+1))
							for at := range text {
								text[at] = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_"[r.Intn(64)]
							}
							if _, err := c.Put(k, fmt.Appendf(nil, `{"n":%d,"s":"%s"}`, r.Int63(), text)); err != nil {
								t.Fatal(err)
							}
						}
						written = append(written, k)
					}
					overlay, reserved := c.overlay(), map[string]uint32{}
					for _, k := range written {
						route, ok := c.primaryRouter.Load().Route(k)
						if !ok {
							t.Fatal("no route")
						}
						if slot, found := overlay.bucketSlot(route.Bucket); found && overlay.pendingBucket(route.Bucket) {
							reserved[string(k)] = overlay.buckets[slot].reservedBytes.Load() - overlay.parentBytes
						}
					}
					if err := c.Flush(); err != nil {
						t.Fatal(err)
					}
					for k, bytes := range reserved {
						route, _ := c.primaryRouter.Load().Route([]byte(k))
						if route.Ref.Length > bytes {
							t.Fatalf("round %d: the leaf of %s takes %d bytes and reserved %d", round, k, route.Ref.Length, bytes)
						}
						checked++
					}
				}
				if checked == 0 {
					t.Fatal("no leaf waited for a checkpoint")
				}
			})
		}
	}
}
