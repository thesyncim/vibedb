package durable

import (
	"encoding/hex"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// A changed row can leave the other rows of its leaf compressing worse, so a
// delete or a shorter value can make a nearly full leaf too large for any
// extent. The checkpoint must still succeed and keep every row.
func TestCheckpointKeepsFullLeafThatCompressesWorse(t *testing.T) {
	for _, change := range []string{"delete", "shorten"} {
		t.Run(change, func(t *testing.T) {
			file, err := os.Create(filepath.Join(t.TempDir(), "table"))
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			options := Options{MaxDocumentBytes: 4096, InlineValueBytes: 1024, MaxBatchDocuments: 500}
			table, err := Create(file, options)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = table.Close() }()
			rng := rand.New(rand.NewChaCha8([32]byte{7}))
			const rows, perBatch = 6000, 500
			want := make(map[string]string, rows)
			for start := 0; start < rows; start += perBatch {
				if err := table.Update(func(batch *WriteBatch) error {
					for row := start; row < start+perBatch; row++ {
						raw := make([]byte, 60+rng.IntN(300))
						for i := range raw {
							raw[i] = byte(rng.Uint32())
						}
						key := fmt.Sprintf("key-%08d", row)
						want[key] = fmt.Sprintf(`{"p":"%s","v":%d}`, hex.EncodeToString(raw), rng.IntN(100))
						if err := batch.Put([]byte(key), []byte(want[key])); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}
			if err := table.Flush(); err != nil {
				t.Fatal(err)
			}
			const rounds = 12
			for round := range rounds {
				seen := make(map[storeio.BucketID]bool)
				for row := round; row < rows; row += rounds {
					key := fmt.Sprintf("key-%08d", row)
					route, _ := table.primaryRouter.Load().Route([]byte(key))
					if seen[route.Bucket] {
						continue
					}
					seen[route.Bucket] = true
					if change == "delete" {
						if _, err := table.Delete([]byte(key)); err != nil {
							t.Fatalf("round %d: %v", round, err)
						}
						delete(want, key)
						continue
					}
					want[key] = want[key][:20] + `","v":1}`
					if _, err := table.Put([]byte(key), []byte(want[key])); err != nil {
						t.Fatalf("round %d: %v", round, err)
					}
				}
				if err := table.Flush(); err != nil {
					t.Fatalf("round %d: %v", round, err)
				}
			}
			check := func() {
				t.Helper()
				snapshot, err := table.Snapshot()
				if err != nil {
					t.Fatal(err)
				}
				defer snapshot.Close()
				seen := 0
				if err := snapshot.RangeRaw(func(key, value []byte) error {
					if seen++; want[string(key)] != string(value) {
						return fmt.Errorf("row %s is %s, want %s", key, value, want[string(key)])
					}
					return nil
				}); err != nil || seen != len(want) {
					t.Fatalf("%d rows, want %d: %v", seen, len(want), err)
				}
			}
			check()
			if err := table.Close(); err != nil {
				t.Fatal(err)
			}
			if table, err = Open(file, options); err != nil {
				t.Fatal(err)
			}
			check()
		})
	}
}
