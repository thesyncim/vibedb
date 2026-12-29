package replapply

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

func testStoreIdentity() StoreIdentity {
	limits := Limits{
		MaxKeyBytes:       MaxKeyBytes,
		MaxDocumentBytes:  MaxDocumentBytes,
		MaxBatchDocuments: MaxDistinctMutations,
		MaxBatchBytes:     MaxBatchBytes,
	}
	return StoreIdentity{
		Format: 0,
		Binding: StoreBinding{
			Distribution:         "orders",
			Shard:                "shard-0",
			AllocationGeneration: 1,
			Authority: Authority{
				SchemaGeneration: 1,
			},
		},
		UserTable:                "orders",
		UserStorage:              "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
		UserPrimaryKeys:          []string{"/id"},
		UserLimits:               limits,
		RelationCount:            1,
		RelationSchemaGeneration: 1,
		Relations: []RelationIdentity{{
			Relation: 1,
			Kind:     RelationJSON,
			Table:    "orders",
			Storage:  "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
			Limits:   limits,
		}},
		Sidecars: CanonicalShardStoreSidecars(),
	}
}

func testPlacement() PlacementProfile {
	return PlacementProfile{
		Format:        PlacementProfileFormat,
		ShardKeys:     []string{"/id"},
		TupleVersion:  distribution.CurrentTupleVersion,
		MapperVersion: distribution.NativeMapperVersion,
		Range: distribution.KeyRange{
			End: distribution.KeyspaceEnd{Max: true},
		},
	}
}

func TestSidecarProfilesAndValidation(t *testing.T) {
	base := CanonicalShardStoreSidecars()
	raw, err := json.Marshal(base)
	if err != nil {
		t.Fatalf("marshal shard sidecars: %v", err)
	}
	var decoded ShardStoreSidecarProfile
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal shard sidecars: %v", err)
	}
	if decoded != base {
		t.Fatalf("round-trip mismatch: got %+v want %+v", decoded, base)
	}
	errProfile := errors.New("profile")
	limits := Limits{
		MaxKeyBytes:       MaxKeyBytes,
		MaxDocumentBytes:  MaxDocumentBytes,
		MaxBatchDocuments: MaxDistinctMutations,
		MaxBatchBytes:     MaxBatchBytes,
	}
	if err := ValidateShardStoreSidecarsForLimits(base, limits, errProfile); err != nil {
		t.Fatalf("validate shard sidecars: %v", err)
	}

	apply := CanonicalApplySidecars()
	applyRaw, err := json.Marshal(apply)
	if err != nil {
		t.Fatalf("marshal apply sidecars: %v", err)
	}
	var applyDecoded ApplySidecarProfile
	if err := json.Unmarshal(applyRaw, &applyDecoded); err != nil {
		t.Fatalf("unmarshal apply sidecars: %v", err)
	}
	if applyDecoded != apply {
		t.Fatalf("apply round-trip mismatch: got %+v want %+v", applyDecoded, apply)
	}
	ledgerLimits := Limits{
		MaxKeyBytes:       64,
		MaxDocumentBytes:  requestledger.MaxCommandBytes,
		MaxBatchDocuments: 16,
		MaxBatchBytes:     requestledger.MaxCommandBytes + 1024,
	}
	ledgerSidecars := CanonicalApplySidecarsForLimits(ledgerLimits)
	if ledgerSidecars.SystemRecoveryJournalBytes < CanonicalLedgerApplySidecars().SystemRecoveryJournalBytes {
		t.Fatalf("unexpected ledger sidecar floor: %+v", ledgerSidecars)
	}
}

func TestApplyIdentityJSONRoundTripAndValidation(t *testing.T) {
	id := testStoreIdentity()
	placement := testPlacement()
	retryWindow := uint16(8)
	minBytes, err := ApplyTransactionByteFloor(id, retryWindow, false, 1024, defaultMismatchErr)
	if err != nil {
		t.Fatalf("byte floor: %v", err)
	}
	maxDocs, err := replicatedstate.RequiredBundleTransactionDocuments(MaxDistinctMutations, retryWindow, true)
	if err != nil {
		t.Fatalf("required txn docs: %v", err)
	}
	opts := ApplyOptions{
		MaxSessions: 16,
		RetryWindow: retryWindow,
		TxnLimits: durable.TxnLimits{
			MaxTables:    4,
			MaxDocuments: maxDocs,
			MaxBytes:     minBytes,
		},
		Placement: placement,
	}
	if err := ValidateApplyOptions(id, opts, defaultMismatchErr); err != nil {
		t.Fatalf("validate options: %v", err)
	}
	meta := NewApplyMeta(id, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", opts)
	if err := meta.Validate(&id, defaultMismatchErr); err != nil {
		t.Fatalf("validate meta: %v", err)
	}
	if !meta.MatchesOptions(id, opts, defaultMismatchErr) {
		t.Fatal("expected meta to match its own options")
	}
	raw, err := json.Marshal(meta.Identity())
	if err != nil {
		t.Fatalf("marshal apply identity: %v", err)
	}
	var decoded ApplyIdentity
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal apply identity: %v", err)
	}
	if !decoded.Equal(meta.Identity()) {
		t.Fatalf("round-trip identity mismatch")
	}
	if err := ValidateApplyIdentity(decoded, id, defaultMismatchErr); err != nil {
		t.Fatalf("validate decoded identity: %v", err)
	}
	// Unknown field rejection.
	tampered := bytes.Replace(raw, []byte(`"format":0`), []byte(`"extra":1,"format":0`), 1)
	if err := json.Unmarshal(tampered, &decoded); err == nil {
		t.Fatal("expected unknown field to fail")
	}
}

func TestShardStoreIdentityAndFenceJSON(t *testing.T) {
	id, err := RandomShardStoreIdentity(ShardStoreBinding{
		Distribution:         "orders",
		Shard:                "shard-0",
		AllocationGeneration: 3,
	})
	if err != nil {
		t.Fatalf("random identity: %v", err)
	}
	raw, err := json.Marshal(id)
	if err != nil {
		t.Fatalf("marshal shard store identity: %v", err)
	}
	var got ShardStoreIdentity
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("unmarshal shard store identity: %v", err)
	}
	if got != id {
		t.Fatalf("got %+v want %+v", got, id)
	}
	fence := ShardStoreFence{OwnershipEpoch: 2, RoutingVersion: 5}
	fraw, err := json.Marshal(fence)
	if err != nil {
		t.Fatalf("marshal fence: %v", err)
	}
	var gotFence ShardStoreFence
	if err := json.Unmarshal(fraw, &gotFence); err != nil {
		t.Fatalf("unmarshal fence: %v", err)
	}
	if gotFence != fence {
		t.Fatalf("got %+v want %+v", gotFence, fence)
	}
	if err := ValidateShardStoreFence(ShardStoreFence{OwnershipEpoch: 0, RoutingVersion: 1}); !errors.Is(err, distribution.ErrOwnershipEpoch) {
		t.Fatalf("expected ErrOwnershipEpoch, got %v", err)
	}
	if err := ValidateShardStoreFence(ShardStoreFence{OwnershipEpoch: 1, RoutingVersion: 0}); !errors.Is(err, distribution.ErrRoutingVersion) {
		t.Fatalf("expected ErrRoutingVersion, got %v", err)
	}
}

func TestRelationDirectoryRoundTrip(t *testing.T) {
	dir := t.TempDir()
	digest := sha256.Sum256([]byte("validator"))
	entries := []AddedRelation{{
		Name:             "orders_idx_customer",
		Storage:          RelationStorageName("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "orders_idx_customer"),
		IndexID:          7,
		Incarnation:      1,
		LocatorCount:     1,
		KeyEncoding:      1,
		KeyArity:         1,
		TupleVersion:     distribution.CurrentTupleVersion,
		MapperVersion:    distribution.NativeMapperVersion,
		BucketBits:       8,
		ValidationDigest: digest,
		Limits:           Limits{MaxKeyBytes: 256, MaxDocumentBytes: 1024, MaxBatchDocuments: 8, MaxBatchBytes: 8192},
	}}
	syncDir := func(string) error { return nil }
	if err := WriteRelationDirectory(dir, entries, syncDir, defaultMismatchErr); err != nil {
		t.Fatalf("write relation directory: %v", err)
	}
	got, err := ReadRelationDirectory(dir, defaultMismatchErr)
	if err != nil {
		t.Fatalf("read relation directory: %v", err)
	}
	if len(got) != 1 || got[0] != entries[0] {
		t.Fatalf("got %+v want %+v", got, entries)
	}
	// Corrupt envelope must fail.
	path := filepath.Join(dir, RelationDirectoryName)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read raw: %v", err)
	}
	data[len(data)-1] ^= 0xff
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("write corrupt: %v", err)
	}
	if _, err := ReadRelationDirectory(dir, defaultMismatchErr); err == nil {
		t.Fatal("expected corrupt relation directory to fail")
	}
}

func TestRejectLocalUniqueIndexesAndWALBaseHelpers(t *testing.T) {
	errProfile := errors.New("profile")
	if err := RejectLocalUniqueIndexes([]store.IndexDefinition{{Name: "u", Unique: true}}, errProfile); !errors.Is(err, errProfile) {
		t.Fatalf("expected unique index rejection, got %v", err)
	}
	if err := RejectLocalUniqueIndexes([]store.IndexDefinition{{Name: "nu", Unique: false}}, errProfile); err != nil {
		t.Fatalf("unexpected non-unique rejection: %v", err)
	}
	if !EqualWALBaseTable([]byte("orders"), "orders") || EqualWALBaseTable([]byte("orders"), "order") {
		t.Fatal("EqualWALBaseTable mismatch")
	}
	id := testStoreIdentity()
	owned := testPlacement().Range
	stateBinding := StateBindingAt(id, owned)
	if !WALBaseBindingMatches(stateBinding, id, owned) {
		t.Fatal("expected exact binding match")
	}
	stateBinding.SchemaGeneration++
	if !WALBaseBindingMatches(stateBinding, id, owned) {
		t.Fatal("expected forward schema generation to match")
	}
	stateBinding.SchemaGeneration = 0
	if WALBaseBindingMatches(stateBinding, id, owned) {
		t.Fatal("expected regressed schema generation to fail")
	}
}
