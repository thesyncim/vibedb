package rf3testfixture

import (
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
)

func TestProcessMemberManifestIsCanonicalJSONWithColdEnrollment(t *testing.T) {
	root := t.TempDir()
	var nodes [3]rafttransport.NodeID
	for index := range nodes {
		nodes[index][0] = byte(index + 1)
	}
	identity := raftstore.Identity{Distribution: "catalog", Shard: "controlplane",
		AllocationGeneration: 7, MemberID: 1, StoreID: [16]byte{11},
		ClusterID: [16]byte{1}, ClusterIncarnation: [16]byte{2},
		ShardIncarnation: [16]byte{3}, GroupID: [16]byte{4}}
	controlRoot := filepath.Join(root, "shared-control")
	options := ProcessMemberOptions{Root: root, ControlRoot: controlRoot, Identity: identity,
		Apply: sqldriver.ReplicatedApplyOptions{MaxSessions: 96, RetryWindow: 16,
			TxnLimits:                  durable.TxnLimits{MaxCollections: 16, MaxDocuments: 2048, MaxBytes: 256 << 20},
			RequestLedgerCapacityBytes: 64 << 20, RequestLedgerCleanupReserveBytes: 8 << 20,
			RequestLedgerRangeStart: [32]byte{0x20}, RequestLedgerRangeEnd: [32]byte{0x90},
			RequestLedgerRangeIdentity: [32]byte{0x5a},
			Placement: sqldriver.ReplicatedPlacementProfile{ShardKeys: []string{"/home"},
				Format: sqldriver.ReplicatedPlacementProfileFormat, TupleVersion: distribution.CurrentTupleVersion,
				MapperVersion: distribution.NativeMapperVersion}},
		Key: raftstore.Key{ID: "rf3-command-key"},
		WAL: raftstore.Options{MaxFileBytes: 1, MaxRecordBytes: 2, MaxRecords: 3,
			MaxEntries: 4, MaxLiveBytes: 5}, Bootstrap: InitialBootstrap([]uint64{1, 2, 3}),
		Listeners: ProcessListeners{Peer: "127.0.0.1:1", Native: "127.0.0.1:2",
			Snapshot: "127.0.0.1:3", Control: "127.0.0.1:4"},
		Credential: Credential{Certificate: "/cert", Key: "/key"}, Roots: "/roots",
		AuthorizationPolicy: "/policy", Nodes: nodes,
		PeerAddresses: [3]string{"127.0.0.1:1", "127.0.0.1:5", "127.0.0.1:6"},
		Target: &ProcessTarget{MemberID: 4, NodeID: [16]byte{9}, StoreID: [16]byte{10},
			NodeIncarnation: 11, Listeners: ProcessListeners{Peer: "127.0.0.1:7",
				Native: "127.0.0.1:8", Snapshot: "127.0.0.1:9", Control: "127.0.0.1:10"}},
	}
	prepared := &PreparedMember{WALPath: filepath.Join(root, "member.wal"),
		SQLPath: filepath.Join(root, "member.vdb")}
	raw := processMemberManifest(options, prepared,
		filepath.Join(root, "identity.json"), filepath.Join(root, "apply.json"), filepath.Join(root, "key"))
	document, err := vibejson.Parse(raw)
	if err != nil {
		t.Fatalf("generated invalid process manifest: %s: %v", raw, err)
	}
	for _, field := range []string{"enrolled_target", "replica_control", "split_control"} {
		if _, found := document.Get(field); !found {
			t.Fatalf("incomplete process manifest: missing %q", field)
		}
	}
	route, _ := document.Get("route")
	if got := processManifestTestText(t, route, "member_root"); got != root {
		t.Fatalf("member_root=%q want data root %q", got, root)
	}
	replicaControl, _ := document.Get("replica_control")
	if got := processManifestTestText(t, replicaControl, "source_data_root"); got != controlRoot {
		t.Fatalf("source_data_root=%q want shared control root %q", got, controlRoot)
	}
	splitControl, _ := document.Get("split_control")
	registry, found := splitControl.Get("child_registry")
	if !found {
		t.Fatal("split control has no child registry")
	}
	if got := processManifestTestText(t, registry, "root"); got != filepath.Join(root, "split-children") {
		t.Fatalf("split child root=%q", got)
	}
	childWAL, found := registry.Get("wal")
	if !found {
		t.Fatal("split child registry has no WAL")
	}
	if got := processManifestTestText(t, childWAL, "key_material_path"); got != filepath.Join(root, "key") {
		t.Fatalf("split child WAL key=%q", got)
	}
	childApply, found := registry.Get("apply")
	shardKeysVal, hasKeys := childApply.Get("shard_keys")
	firstKey, hasFirst := shardKeysVal.Index(0)
	firstText, okText := firstKey.Text()
	if !found || !hasKeys || !hasFirst || !okText || firstText != "/home" {
		t.Fatal("child apply lost role-specific canonical primary key")
	}
	for _, field := range []string{"request_ledger_capacity_bytes", "request_ledger_cleanup_reserve_bytes",
		"request_ledger_range_start", "request_ledger_range_end", "request_ledger_range_identity"} {
		if _, found := childApply.Get(field); !found {
			t.Fatalf("child apply missing current grammar field %q", field)
		}
	}
	for _, field := range []struct {
		name string
		want uint64
	}{
		{"max_sessions", 96}, {"retry_window", 16}, {"max_collections", 16},
		{"max_documents", 2048}, {"max_bytes", 256 << 20},
		{"request_ledger_capacity_bytes", 64 << 20}, {"request_ledger_cleanup_reserve_bytes", 8 << 20},
	} {
		value, _ := childApply.Get(field.name)
		if actual, ok := value.Uint64(); !ok || actual != field.want {
			t.Fatalf("child apply %s=%d want=%d", field.name, actual, field.want)
		}
	}
	if got := processManifestTestText(t, childApply, "request_ledger_range_identity"); got != "5a00000000000000000000000000000000000000000000000000000000000000" {
		t.Fatalf("child ledger range identity=%q", got)
	}
}

func processManifestTestText(t testing.TB, document vibejson.Value, key string) string {
	t.Helper()
	value, found := document.Get(key)
	if !found {
		t.Fatalf("process manifest has no %q", key)
	}
	text, ok := value.Text()
	if !ok {
		t.Fatalf("process manifest %q is not text", key)
	}
	return text
}
