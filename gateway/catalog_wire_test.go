package gateway

import (
	"bytes"
	"testing"

	"github.com/thesyncim/vibejson"
)

func populatedWireCatalog() persistedCatalog {
	return persistedCatalog{
		Version: catalogVersion, Generation: ^uint64(0),
		Distributions:    []persistedDistribution{{Name: "escaped\n<&>\u2028\xff", Arity: -1, BucketBits: 8}},
		Placements:       []persistedPlacement{{Columns: []string{"id", "name"}, Colocated: true, TenantPath: "foo", AffinityGroup: "bar"}},
		Indexes:          []persistedIndex{{Flags: 1, Lifecycle: 2, Paths: []string{}, LocatorPaths: []string{"id"}, PrimaryPaths: []string{"k"}, Relation: "r"}},
		Statistics:       []TableStatistics{{Table: "orders"}},
		Manifests:        []persistedManifest{{Shards: []persistedShard{{End: "ff", EndMax: true, Epoch: 1, Leaders: []string{"a"}}}}},
		Endpoints:        []persistedEndpoint{},
		ReplicatedShards: []persistedReplicatedShard{{Replicas: []persistedReplicatedReplica{{Member: 42}}, EnrolledTarget: &persistedReplicatedReplica{}, RetiringSource: &persistedReplicatedReplica{}, SplitOrigin: &persistedReplicatedSplitOrigin{Child: 1, Receipts: []byte{0, 255, 1, 2}}}},
		ReplicatedTables: []persistedReplicatedTable{{CreateTable: "CREATE TABLE t", PrimaryKeys: []string{"id"}}},
		TableRetirement:  &persistedReplicatedTableRetirement{Operation: "op"},
		RequestLedger:    &persistedDurableRequestLedgerTopology{Ranges: []persistedDurableRequestLedgerRange{{End: "ff"}}},
		Lineage:          &persistedCatalogLineage{ShardGenerationHighWaters: []uint64{1, ^uint64(0)}},
	}
}

func TestCatalogWireCompatibility(t *testing.T) {
	for _, pc := range []persistedCatalog{{}, populatedWireCatalog()} {
		want, err := vibejson.Marshal(&pc)
		if err != nil {
			t.Fatal(err)
		}
		got, err := marshalBootstrapCatalog(&pc)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("catalog bytes changed (%v)\ngot %s\nwant %s", err, got, want)
		}
	}
}

func BenchmarkCatalogWire(b *testing.B) {
	pc := populatedWireCatalog()
	pc.Generation = 1
	pc.Statistics = nil
	pc.ReplicatedShards[0].SplitOrigin = nil
	for _, tc := range []struct {
		name   string
		encode func(*persistedCatalog) ([]byte, error)
	}{{"reflect", vibejson.Marshal[persistedCatalog]}, {"generated", marshalPersistedCatalog}} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := tc.encode(&pc); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
