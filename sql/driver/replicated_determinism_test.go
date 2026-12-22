package driver

import (
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// Replicas apply one log entry at different times. Each test applies the same
// entry on two of them, before and after a wait: what they decide and store
// must be the same.

func determinismMeta(field schemaFieldMeta, checks ...string) *tableMeta {
	return &tableMeta{PrimaryKey: "/id", Schema: &schemaMeta{Fields: []schemaFieldMeta{
		{Path: "/id", Types: uint16(sqlast.TypeString), Required: true}, field,
	}}, Checks: checks}
}

func TestReplicaCheckIgnoresLocalTime(t *testing.T) {
	at := time.Now().Add(300 * time.Millisecond).UTC().Format("2006-01-02T15:04:05.000000Z")
	apply := func() replicatedstate.MutationValidation {
		v, key, row := employeeValidator(t)
		v.meta = determinismMeta(schemaFieldMeta{Path: "/name"}, `'`+at+`'::timestamptz <= now()`)
		return v.ValidatePut(key, row)
	}
	first := apply()
	time.Sleep(400 * time.Millisecond)
	if second := apply(); first != second {
		t.Fatalf("one replica decided %v, a later one %v", first, second)
	}
}

func TestReplicaConflictDefaultIsDeterministic(t *testing.T) {
	statement, err := sqlast.ParseStatement(`INSERT INTO employees (id) VALUES ('unused') ON CONFLICT DO UPDATE SET name = DEFAULT`)
	if err != nil {
		t.Fatal(err)
	}
	for _, expr := range []string{`now()`, `clock_timestamp()`, `gen_random_uuid()`} {
		t.Run(expr, func(t *testing.T) {
			apply := func() string {
				v, key, current := employeeValidator(t)
				v.meta = determinismMeta(schemaFieldMeta{Path: "/name", Types: uint16(sqlast.TypeString), DefaultSQL: expr})
				payload, err := EncodeReplicatedConflictValue(current, statement.Insert.OnConflictUpdate, nil, nil)
				if err != nil {
					t.Fatal(err)
				}
				row, program, _ := replication.OpenConflictValue(payload)
				value, _, code := v.MaterializeConflict(key, row, program, current, true)
				if code != replicatedstate.MutationValidationAccept {
					t.Fatalf("code %v", code)
				}
				return string(value)
			}
			first := apply()
			time.Sleep(2 * time.Millisecond)
			if second := apply(); first != second {
				t.Fatalf("replicas stored different rows:\n%s\n%s", first, second)
			}
		})
	}
}

// A CHECK is a rule for writing a row. PostgreSQL never applies it again to a
// row already stored, so time passing cannot make one undeletable or a
// snapshot invalid.
func TestReplicaStoredRowOutlivesItsCheck(t *testing.T) {
	v, key, row := employeeValidator(t)
	// The row was written while this held; its time has passed since.
	v.meta = determinismMeta(schemaFieldMeta{Path: "/name"}, `'2001-01-01T00:00:00Z'::timestamptz > now()`)
	if got := v.ValidateDeleteOwnership(key, row, true, v.placement.target); got != replicatedstate.MutationValidationAccept {
		t.Errorf("DELETE of a stored row: %v", got)
	}
	if got := v.ValidateImageRow(key, row); got != replicatedstate.MutationValidationAccept {
		t.Errorf("snapshot audit of a stored row: %v", got)
	}
}
