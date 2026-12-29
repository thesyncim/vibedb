package clusterdriver

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
)

func testRefusalValidator(t testing.TB) (*replicatedSQLMutationValidator, []byte, []byte, []byte) {
	t.Helper()
	primary, err := vibejson.CompilePointer("/id")
	if err != nil {
		t.Fatal(err)
	}
	schema, err := store.CompileSchema(store.SchemaDefinition{
		Root: store.SchemaObject,
		Fields: []store.SchemaField{
			{Path: "/id", Types: store.SchemaString, Required: true},
			{Path: "/name", Types: store.SchemaString, Required: true},
			{Path: "/qty", Types: store.SchemaInteger, Required: true},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	identity := ReplicatedShardStoreIdentity{
		UserPrimaryKeys: []string{"/id"},
		UserLimits:      ReplicatedShardStoreLimits{MaxKeyBytes: 256, MaxDocumentBytes: 4096},
	}
	tbl := sqldriver.AsTableHost(sqldriver.NewStagingTableFull(
		&tableMeta{
			PrimaryKey: "/id",
			Checks:     []string{"qty > 0"},
			CheckNames: []string{"qty_positive"},
		},
		schema, primary, nil, nil, nil,
	))
	v := newReplicatedSQLMutationValidator(identity, tbl, testReplicatedApplyOptions().Placement)
	goodDoc := []byte(`{"id":"employee-0001","name":"ok","qty":5}`)
	badCheck := []byte(`{"id":"employee-0001","name":"bad","qty":-1}`)
	keyStr, err := documentKey(goodDoc, "/id", primary, 256)
	if err != nil {
		t.Fatal(err)
	}
	return v, []byte(keyStr), goodDoc, badCheck
}

func TestReplicatedSQLValidatorDetailedRefusal(t *testing.T) {
	v, key, _, _ := testRefusalValidator(t)
	var refusal replicatedstate.MutationRefusal
	cases := []struct {
		name      string
		doc       string
		wantVal   replicatedstate.MutationValidation
		wantState [5]byte
		wantDet   string
	}{
		{"accept", `{"id":"employee-0001","name":"ok","qty":5}`, replicatedstate.MutationValidationAccept, [5]byte{}, ""},
		{"not_null", `{"id":"employee-0001","qty":5}`, replicatedstate.MutationValidationNotNull, replicatedstate.SQLStateNotNullViolation, "name"},
		{"type", `{"id":"employee-0001","name":123,"qty":5}`, replicatedstate.MutationValidationType, replicatedstate.SQLStateInvalidTextRep, "name"},
		{"check", `{"id":"employee-0001","name":"bad","qty":-1}`, replicatedstate.MutationValidationType, replicatedstate.SQLStateCheckViolation, "qty_positive"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			refusal.Reset()
			got := v.ValidatePutDetailed(key, []byte(tc.doc), nil, &refusal)
			if got != tc.wantVal {
				t.Fatalf("validation = %d, want %d", got, tc.wantVal)
			}
			if refusal.SQLState != tc.wantState || refusal.DetailString() != tc.wantDet {
				t.Fatalf("refusal = (%q, %q), want (%q, %q)", refusal.SQLState, refusal.DetailString(), tc.wantState, tc.wantDet)
			}
		})
	}
}
