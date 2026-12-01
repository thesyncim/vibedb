package gateway

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/shardservice"
)

// restoreAuditImage is one detached per-group relation image, shaped like the
// user rows of certified restore artifacts.
type restoreAuditImage struct {
	groups []raftmember.GroupKey
	tables []map[replication.RelationID]string
	rows   []map[replication.RelationID]map[string][]byte
}

func captureRestoreAuditImage(t *testing.T, cluster *rf3DMLCluster) restoreAuditImage {
	t.Helper()
	image := restoreAuditImage{}
	for _, shard := range []struct {
		dist  distribution.DistributionName
		shard distribution.ShardID
	}{{"data", "left"}, {"data", "right"}, {"accounts-email", "accounts-email-all"}, {"archive-email", "archive-email-all"}} {
		route, ok := cluster.snapshot.ResolveReplicatedRoute(shard.dist, shard.shard, nil)
		if !ok {
			t.Fatalf("missing route %s/%s", shard.dist, shard.shard)
		}
		cluster.mu.Lock()
		relations := make(map[replication.RelationID]map[string][]byte)
		for relation, rows := range cluster.kv[route.Group] {
			relations[relation] = maps.Clone(rows)
		}
		cluster.mu.Unlock()
		image.groups = append(image.groups, route.Group)
		image.tables = append(image.tables, cluster.groupTable[route.Group])
		image.rows = append(image.rows, relations)
	}
	return image
}

func (image restoreAuditImage) source(globals map[string]bool) restoreIndexSource {
	return func(_ context.Context, ordinal int, visit restoreIndexVisit) ([]replicatedstate.SnapshotArtifactRelation, error) {
		var relations []replicatedstate.SnapshotArtifactRelation
		for _, relation := range slices.Sorted(maps.Keys(image.tables[ordinal])) {
			rows := image.rows[ordinal][relation]
			for _, key := range slices.Sorted(maps.Keys(rows)) {
				visit(relation, []byte(key), rows[key])
			}
			kind := replicatedstate.RelationJSON
			if globals[image.tables[ordinal][relation]] {
				kind = replicatedstate.RelationGlobalIndex
			}
			relations = append(relations, replicatedstate.SnapshotArtifactRelation{
				Relation: relation, Kind: kind, Collection: []byte(image.tables[ordinal][relation]),
				Rows: uint64(len(rows)),
			})
		}
		return relations, nil
	}
}

func (image restoreAuditImage) clone() restoreAuditImage {
	result := restoreAuditImage{groups: image.groups, tables: slices.Clone(image.tables)}
	for _, group := range image.rows {
		relations := make(map[replication.RelationID]map[string][]byte)
		for relation, rows := range group {
			relations[relation] = maps.Clone(rows)
		}
		result.rows = append(result.rows, relations)
	}
	return result
}

func auditRestoreImage(t *testing.T, snapshot *Snapshot, image restoreAuditImage, globals map[string]bool) error {
	t.Helper()
	audit, err := newRestoreIndexAuditor(snapshot, image.groups)
	if err != nil {
		return err
	}
	return audit.run(t.Context(), image.source(globals))
}

// TestRestoreIndexAuditProvesGlobalIndexesAcrossGroups drives real gateway
// writes (inserts and an email-changing update) into a four-group RF3 image
// whose index relation is placed independently of its base shards, then
// proves the restore audit accepts the consistent image and names every kind
// of disagreement a verbatim restore would otherwise serve.
func TestRestoreIndexAuditProvesGlobalIndexesAcrossGroups(t *testing.T) {
	cluster, _ := newRF3DMLCluster(t)
	ctx := rf3TestAuthContext(t)
	left := cluster.findKeysOnShard("left", "aud", 2)
	right := cluster.findKeysOnShard("right", "aud", 2)
	for i, id := range append(left, right...) {
		cluster.seedAccount(ctx, id, "free", id+"@example", true, i)
	}
	targets, handled, err := cluster.planner.planReplicatedSQLTransactionWithData(ctx, cluster.snapshot, []Query{{
		SQL:    `UPDATE accounts SET email = email || '.moved' WHERE id = ?`,
		Params: []shardservice.Param{shardservice.StringParam(right[0])}, Class: ClassBatch,
	}}, cluster.planner.profileFor(ClassBatch), cluster.data)
	if err != nil || !handled {
		t.Fatalf("plan email update: handled=%v err=%v", handled, err)
	}
	if _, err = cluster.applyTargets(targets); err != nil {
		t.Fatal(err)
	}
	globals := map[string]bool{"accounts_email": true, "archive_email": true, "shadow_email": true}
	image := captureRestoreAuditImage(t, cluster)
	if got := len(image.rows[2][4]); got != 4 {
		t.Fatalf("independently placed index entries = %d, want 4", got)
	}
	if err = auditRestoreImage(t, cluster.snapshot, image, globals); err != nil {
		t.Fatalf("consistent cross-group image refused: %v", err)
	}

	refuse := func(name string, mutate func(restoreAuditImage), want ...string) {
		t.Helper()
		tampered := image.clone()
		mutate(tampered)
		err := auditRestoreImage(t, cluster.snapshot, tampered, globals)
		if !errors.Is(err, ErrRestoreGlobalIndex) {
			t.Fatalf("%s: audit accepted inconsistent image: %v", name, err)
		}
		t.Logf("%s: %v", name, err)
		for _, fragment := range want {
			if !strings.Contains(err.Error(), fragment) {
				t.Fatalf("%s: refusal %q does not name %q", name, err, fragment)
			}
		}
	}
	someEntry := func(image restoreAuditImage) string {
		return slices.Sorted(maps.Keys(image.rows[2][4]))[0]
	}
	refuse("missing entry", func(image restoreAuditImage) {
		delete(image.rows[2][4], someEntry(image))
	}, "missing: base row", `relation "accounts_email"`, `base "accounts"`)
	refuse("orphan entry", func(image restoreAuditImage) {
		key := someEntry(image)
		image.rows[2][4]["\x01orphan"+key] = image.rows[2][4][key]
	}, "orphan: index entry")
	refuse("base row without indexed field", func(image restoreAuditImage) {
		for key := range image.rows[0][1] {
			image.rows[0][1][key] = []byte(`{"id":"` + left[0] + `","tier":"free"}`)
			break
		}
	}, "has no index entry", "orphan: index entry")
	refuse("stale locator", func(image restoreAuditImage) {
		key := someEntry(image)
		image.rows[2][4][key] = []byte(`["` + right[1] + `"]`)
	}, "missing: base row", "orphan: index entry")
	refuse("wrong fence marker", func(image restoreAuditImage) {
		image.rows[2][4]["\x00"] = []byte("[19,2]")
	}, "fence marker")
	refuse("undeclared global relation", func(image restoreAuditImage) {
		image.tables[3] = map[replication.RelationID]string{5: "archive_email", 6: "shadow_email"}
		image.rows[3][6] = map[string][]byte{"\x01k": []byte(`["x"]`)}
	}, "no ready catalog index describes")
}
