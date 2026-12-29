package clusterdriver

import (
	"errors"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/store/durable"
)

func TestChildReservationRetrySettlesCatalogBeforeAcknowledging(t *testing.T) {
	for _, afterRename := range []bool{false, true} {
		name := "before-rename"
		if afterRename {
			name = "directory-fence"
		}
		t.Run(name, func(t *testing.T) {
			catalog, reserved := childReservationCatalogFixture(t)
			base := *catalogGetReplicatedShardStore(catalog.CatalogHost())
			catalogSetReplicatedChildApply(catalog.CatalogHost(), nil)
			root := t.TempDir()
			parent := filepath.Join(root, "catalog-parent")
			injected := errors.New("injected directory fence")
			blocked, fences := true, 0
			core := sqldriver.NewStagingDatabaseWithPath(
				filepath.Join(parent, "catalog.vdb"), root, &catalog,
				func(string) error {
					fences++
					if blocked && afterRename {
						return injected
					}
					return nil
				},
			)
			if afterRename {
				if err := os.Mkdir(parent, 0o700); err != nil {
					t.Fatal(err)
				}
			}
			db := wrapOpenedDatabase(sqldriver.DatabaseCoreStoreOps(core))
			if err := db.ReserveReplicatedChildApply(base, reserved); err == nil {
				t.Fatal("faulted reservation acknowledged")
			}
			if !sqldriver.DatabaseCoreStoreOps(core).Catalog().HasReplicatedChildApply() {
				t.Fatal("lost pending reservation")
			}
			for range 2 {
				if err := db.ReserveReplicatedChildApply(base, reserved); !errors.Is(err, durable.ErrCommitOutcomeUnknown) {
					t.Fatalf("retry acknowledged unsettled catalog: %v", err)
				}
				if _, found, err := db.ReplicatedChildApplyReservation(base); found || !errors.Is(err, durable.ErrCommitOutcomeUnknown) {
					t.Fatalf("read advertised unsettled reservation: found=%t err=%v", found, err)
				}
			}
			blocked = false
			if !afterRename {
				if err := os.Mkdir(parent, 0o700); err != nil {
					t.Fatal(err)
				}
			}
			if err := db.ReserveReplicatedChildApply(base, reserved); err != nil {
				t.Fatal(err)
			}
			if sqldriver.DatabaseCoreStoreOps(core).CatalogWritePending() || sqldriver.DatabaseCoreStoreOps(core).CatalogFencePending() {
				t.Fatal("acknowledged pending publication")
			}
			got, found, err := db.ReplicatedChildApplyReservation(base)
			if err != nil || !found || !got.Equal(reserved) {
				t.Fatalf("settled reservation: %+v %t %v", got, found, err)
			}
			raw, exists, err := sqldriver.ReadCatalogFile(sqldriver.DatabaseCoreStoreOps(core).Path())
			if err != nil || !exists {
				t.Fatalf("read catalog: exists=%t err=%v", exists, err)
			}
			var reopened catalogFileVibe
			if err := sqldriver.DecodeCatalogJSON(raw, &reopened); err != nil {
				t.Fatal(err)
			}
			reopenedCat := catalogFile(reopened)
			if childApply := catalogGetReplicatedChildApply(reopenedCat.CatalogHost()); childApply == nil || !childApply.identity().Equal(reserved) {
				t.Fatal("acknowledged reservation missing from persisted catalog")
			}
			before := fences
			if err := db.ReserveReplicatedChildApply(base, reserved); err != nil {
				t.Fatal(err)
			}
			if fences != before {
				t.Fatal("settled exact retry performed extra durability I/O")
			}
		})
	}
}
