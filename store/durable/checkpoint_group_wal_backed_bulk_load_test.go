package durable

import (
	"encoding/binary"
	"fmt"
	"strings"
	"testing"
)

// TestCheckpointGroupWALBackedBulkLoadSplits loads ascending rows in
// 500-row updates, the shape of a SQL bulk INSERT applied by an RF3 replica,
// with small resident budgets so every structural split competes with dirty
// device-silent frames. Every update must apply: an apply-time split refusal
// crashes the replica.
func TestCheckpointGroupWALBackedBulkLoadSplits(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts func(*Options)
	}{
		{"resident", func(o *Options) { o.ResidentBytes = 46 << 20 }},
		{"queue", func(o *Options) { o.QueueSlots = 2 }},
		{"queue-resident", func(o *Options) { o.QueueSlots = 2; o.ResidentBytes = 46 << 20 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			sys, user, _, group, cleanup := createWALBackedTestGroupWith(t, dir, 1024, tc.opts)
			defer cleanup()
			members := []NamedTable{{Name: "system", Table: sys}, {Name: "user", Table: user}}
			limits := TxnLimits{MaxTables: 4, MaxDocuments: 1024, MaxBytes: 4 << 20}
			pad := strings.Repeat("x", 40)
			const rows, perUpdate = 60000, 500
			for idx, base := uint64(1), 0; base < rows; idx, base = idx+1, base+perUpdate {
				err := group.UpdateConsecutive(idx, idx, members, limits, func(db *DatabaseBatch) error {
					sb, err := db.TableHandle(sys)
					if err != nil {
						return err
					}
					ub, err := db.TableHandle(user)
					if err != nil {
						return err
					}
					var state [8]byte
					binary.LittleEndian.PutUint64(state[:], idx)
					if err := sb.Put([]byte("state"), state[:]); err != nil {
						return err
					}
					for i := base; i < base+perUpdate; i++ {
						var key [8]byte
						binary.BigEndian.PutUint64(key[:], uint64(i))
						v := fmt.Sprintf(`{"id":%d,"g":%d,"v":"%s%s"}`, i, i%50000, pad,
							splitWorkloadPad(i, idx, 200))
						if err := ub.Put(key[:], []byte(v)); err != nil {
							return err
						}
					}
					return nil
				})
				if err != nil {
					t.Fatalf("update %d (row %d): %v (group %+v)", idx, base, err, group.Stats())
				}
			}
			if err := group.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			if got := user.Stats().DocumentCount; got != rows {
				t.Fatalf("document count %d, want %d", got, rows)
			}
		})
	}
}
