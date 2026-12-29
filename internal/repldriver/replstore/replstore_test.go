package replstore

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
)

func testValidationHost() ValidationHost {
	return ValidationHost{
		Errors: Errors{
			StoreProfile:  errors.New("store profile"),
			StoreIdentity: errors.New("store identity"),
			ApplyMismatch: errors.New("apply mismatch"),
		},
		IndexMethodTin: "tin",
		ValidateStorageIdentity: func(s string) error {
			if s == "" {
				return errors.New("empty storage")
			}
			return nil
		},
		ValidateCatalogTableName: func(s string) error {
			if s == "" {
				return errors.New("empty table")
			}
			return nil
		},
		ValidateShardStoreIdentity: func(i ShardStoreIdentity) error {
			if i.Distribution == "" || i.Shard == "" || i.AllocationGeneration == 0 || i.LogID == ([16]byte{}) {
				return errors.New("invalid shard store identity")
			}
			return nil
		},
		ValidateShardStoreFence: func(f ShardStoreFence) error {
			if f.OwnershipEpoch == 0 || f.RoutingVersion == 0 {
				return errors.New("invalid shard store fence")
			}
			return nil
		},
		UnknownCatalogMember: func(kind, name string) error {
			return errors.New("unknown member: " + name)
		},
		MarkCatalogField:    MarkField,
		CheckValueByteBound: CheckValueByteBound,
	}
}

func testValidBinding() StoreBinding {
	return StoreBinding{
		ClusterID:             [16]byte{1},
		ClusterIncarnation:    [16]byte{2},
		TopologyRecoveryEpoch: 1,
		Distribution:          "default",
		Shard:                 "s0",
		AllocationGeneration:  1,
		ShardIncarnation:      [16]byte{3},
		GroupID:               [16]byte{4},
		MemberID:              1,
		StoreID:               [16]byte{5},
		Authority: AuthorityProfile{
			ActivePolicyGeneration: 1,
			ProtectionEpoch:        1,
			OwnershipEpoch:         1,
			SchemaGeneration:       1,
			RoutingVersion:         1,
			RouteGeneration:        1,
		},
	}
}

func TestConflictTemplateRoundTrip(t *testing.T) {
	action := &sqlast.InsertConflictUpdate{
		Assignments: []sqlast.UpdateAssignment{
			{Column: "count", Value: sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: 5}},
			{Column: "name", Value: sqlast.Operand{Kind: sqlast.OperandExcluded, Text: "name"}},
			{Column: "note", Value: sqlast.Operand{Kind: sqlast.OperandString, Text: "ok"}},
		},
		Where: &sqlast.Expr{
			Kind:  sqlast.ExprCompare,
			Path:  &sqlast.PathExpr{Source: 0, Segments: []sqlast.Segment{{Key: "active"}}},
			Op:    sqlast.OpEq,
			Value: sqlast.Operand{Kind: sqlast.OperandBool, Bool: true},
		},
	}
	paramTypes := make([]query.ParameterType, 6)
	paramTypes[5] = query.ParameterTypeBool
	validNum := func(s string) bool { return len(s) > 0 }

	tpl, ordinals, err := EncodeConflictTemplate(action, paramTypes, validNum)
	if err != nil {
		t.Fatalf("EncodeConflictTemplate: %v", err)
	}
	if len(ordinals) != 1 || ordinals[0] != 5 {
		t.Fatalf("unexpected ordinals: %v", ordinals)
	}

	got, types, err := DecodeConflictTemplate(tpl, validNum)
	if err != nil {
		t.Fatalf("DecodeConflictTemplate: %v", err)
	}
	if len(got.Assignments) != 3 || got.Assignments[0].Value.Ordinal != 0 {
		t.Fatalf("unexpected decoded assignments: %+v", got.Assignments)
	}
	if len(types) != 1 || types[0] != query.ParameterTypeBool {
		t.Fatalf("unexpected decoded param types: %v", types)
	}

	// Trailing byte must fail.
	bad := append(bytes.Clone(tpl), 0x00)
	if _, _, err := DecodeConflictTemplate(bad, validNum); !errors.Is(err, ErrConflictProgram) {
		t.Fatalf("expected ErrConflictProgram for trailing byte, got %v", err)
	}

	// Duplicate assignment column must fail.
	dup := &sqlast.InsertConflictUpdate{
		Assignments: []sqlast.UpdateAssignment{
			{Column: "a", Value: sqlast.Operand{Kind: sqlast.OperandNull}},
			{Column: "a", Value: sqlast.Operand{Kind: sqlast.OperandNull}},
		},
	}
	if _, _, err := EncodeConflictTemplate(dup, nil, validNum); !errors.Is(err, ErrConflictProgram) {
		t.Fatalf("expected ErrConflictProgram for duplicate column, got %v", err)
	}
}

func TestBindingAndLimitsValidation(t *testing.T) {
	h := testValidationHost()
	b := testValidBinding()
	if err := ValidateBinding(b); err != nil {
		t.Fatalf("ValidateBinding: %v", err)
	}
	b.Authority.SchemaGeneration = 0
	if err := ValidateBinding(b); err == nil {
		t.Fatal("expected error for zero schema generation")
	}

	limits := StoreLimits{
		MaxKeyBytes:       MaxKeyBytes,
		MaxDocumentBytes:  MaxDocumentBytes,
		MaxBatchDocuments: MaxDistinctMutations,
		MaxBatchBytes:     MaxBatchBytes,
	}
	if err := ValidateStoreLimits(h, limits); err != nil {
		t.Fatalf("ValidateStoreLimits: %v", err)
	}
	limits.MaxKeyBytes++
	if err := ValidateStoreLimits(h, limits); !errors.Is(err, h.Errors.StoreProfile) {
		t.Fatalf("expected StoreProfile error, got %v", err)
	}
}

func TestLocalIndexDigestDeterminismAndSeparation(t *testing.T) {
	if d := LocalIndexDigest(nil); d != ([sha256.Size]byte{}) {
		t.Fatalf("expected zero digest for empty indexes, got %x", d)
	}
	a := []IndexMetaView{
		{Name: "idx_b", Paths: []string{"/b"}},
		{Name: "idx_a", Paths: []string{"/a"}},
	}
	b := []IndexMetaView{a[1], a[0]}
	if LocalIndexDigest(a) != LocalIndexDigest(b) {
		t.Fatal("expected order-independent LocalIndexDigest")
	}
	unique := []IndexMetaView{
		{Name: "idx_a", Paths: []string{"/a"}, Unique: true},
		{Name: "idx_b", Paths: []string{"/b"}},
	}
	if LocalIndexDigest(b) == LocalIndexDigest(unique) {
		t.Fatal("expected unique flag to change LocalIndexDigest")
	}
	tin := []IndexMetaView{
		{Name: "idx_a", Paths: []string{"/a"}, Method: "tin"},
		{Name: "idx_b", Paths: []string{"/b"}},
	}
	if LocalIndexDigest(b) == LocalIndexDigest(tin) {
		t.Fatal("expected index method to change LocalIndexDigest")
	}
}

func TestStoreIdentityCloneAndEqual(t *testing.T) {
	orig := StoreIdentity{
		Format:                   ReplicatedShardStoreFormat,
		Binding:                  testValidBinding(),
		LogID:                    [16]byte{9},
		UserTable:                "users",
		UserStorage:              "s_users",
		UserPrimaryKeys:          []string{"/id"},
		RelationCount:            1,
		RelationSchemaGeneration: 1,
		Relations: []RelationIdentity{
			{Relation: 1, Kind: RelationJSON, Table: "users", Storage: "s_users"},
		},
	}
	cloned := orig.Clone()
	if !orig.Equal(cloned) {
		t.Fatal("expected cloned identity to equal original")
	}
	cloned.UserPrimaryKeys[0] = "/other"
	cloned.Relations[0].Table = "other"
	if orig.UserPrimaryKeys[0] != "/id" || orig.Relations[0].Table != "users" {
		t.Fatal("expected Clone to isolate backing slices")
	}
}

type testShardStoreIdentityVibe struct {
	h ValidationHost
	v ShardStoreIdentity
}

func (w *testShardStoreIdentityVibe) MarshalVibeJSON(a vibejson.TrustedAppender) vibejson.TrustedAppender {
	return AppendShardStoreIdentity(a, w.v)
}

func (w *testShardStoreIdentityVibe) UnmarshalVibeJSON(c vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	return c, DecodeShardStoreIdentityVibe(w.h, &c, &w.v)
}

type testShardStoreFenceVibe struct {
	h ValidationHost
	v ShardStoreFence
}

func (w *testShardStoreFenceVibe) MarshalVibeJSON(a vibejson.TrustedAppender) vibejson.TrustedAppender {
	return AppendShardStoreFence(a, w.v)
}

func (w *testShardStoreFenceVibe) UnmarshalVibeJSON(c vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	return c, DecodeShardStoreFenceVibe(w.h, &c, &w.v)
}

func TestCatalogJSONRoundTrip(t *testing.T) {
	h := testValidationHost()
	in := testShardStoreIdentityVibe{
		h: h,
		v: ShardStoreIdentity{
			Distribution:         distribution.DistributionName("default"),
			Shard:                distribution.ShardID("s0"),
			AllocationGeneration: distribution.ShardAllocationGeneration(7),
			LogID:                [16]byte{0xab, 0xcd},
		},
	}
	raw, err := vibejson.Marshal(&in)
	if err != nil {
		t.Fatalf("Marshal ShardStoreIdentity: %v", err)
	}
	out := testShardStoreIdentityVibe{h: h}
	if err := vibejson.Unmarshal(raw, &out); err != nil {
		t.Fatalf("Unmarshal ShardStoreIdentity: %v", err)
	}
	if out.v != in.v {
		t.Fatalf("round-trip mismatch: got %+v want %+v", out.v, in.v)
	}

	fenceIn := testShardStoreFenceVibe{
		h: h,
		v: ShardStoreFence{
			OwnershipEpoch: distribution.OwnershipEpoch(3),
			RoutingVersion: distribution.RoutingVersion(11),
		},
	}
	fraw, err := vibejson.Marshal(&fenceIn)
	if err != nil {
		t.Fatalf("Marshal ShardStoreFence: %v", err)
	}
	fenceOut := testShardStoreFenceVibe{h: h}
	if err := vibejson.Unmarshal(fraw, &fenceOut); err != nil {
		t.Fatalf("Unmarshal ShardStoreFence: %v", err)
	}
	if fenceOut.v != fenceIn.v {
		t.Fatalf("fence round-trip mismatch: got %+v want %+v", fenceOut.v, fenceIn.v)
	}
}

func TestAuthorityAndBindingJSONRoundTrip(t *testing.T) {
	h := testValidationHost()
	b := testValidBinding()
	bw := bindingVibeWrap{h: h, v: b}
	data, err := vibejson.Marshal(&bw)
	if err != nil {
		t.Fatalf("Marshal Binding: %v", err)
	}
	got := bindingVibeWrap{h: h}
	if err := vibejson.Unmarshal(data, &got); err != nil {
		t.Fatalf("Unmarshal Binding: %v", err)
	}
	if got.v != b {
		t.Fatalf("binding mismatch: got %+v want %+v", got.v, b)
	}
}

type bindingVibeWrap struct {
	h ValidationHost
	v StoreBinding
}

func (w *bindingVibeWrap) MarshalVibeJSON(a vibejson.TrustedAppender) vibejson.TrustedAppender {
	return AppendBinding(a, w.v)
}

func (w *bindingVibeWrap) UnmarshalVibeJSON(c vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	return c, DecodeBindingVibe(w.h, &c, &w.v)
}
