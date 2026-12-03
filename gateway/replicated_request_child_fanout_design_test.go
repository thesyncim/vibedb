package gateway

import (
	"reflect"
	"testing"

	"github.com/thesyncim/vibedb/internal/requestledger"
)

// This assertion intentionally fails at compile/review time if the current
// parent lifecycle silently grows a second pending-wave authority. Real
// parallel target proposals belong to independently homed child ledgers,
// not an unreviewed relaxation of the single-wave safety invariant.
func TestDurableRequestParentLifecycleRemainsSingleWave(t *testing.T) {
	pending := reflect.TypeOf(requestledger.PendingWaveRecord{})
	for _, field := range []string{"WaveDigest", "PayloadBuildDigest"} {
		if member, ok := pending.FieldByName(field); !ok || member.Type.Kind() != reflect.Array {
			t.Fatalf("missing singular %s witness", field)
		}
	}
	if member, ok := pending.FieldByName("WaveOrdinal"); !ok || member.Type.Kind() != reflect.Uint64 {
		t.Fatal("pending wave lost its singular ordinal")
	}
	head := reflect.TypeOf(requestledger.HeadRecord{})
	if member, ok := head.FieldByName("NextStepOrdinal"); !ok || member.Type.Kind() != reflect.Uint64 {
		t.Fatal("parent head lost its singular next-wave ordinal")
	}
	if member, ok := head.FieldByName("CleanupBuildDigest"); !ok || member.Type.Kind() != reflect.Array {
		t.Fatal("parent head lost its singular payload-cleanup fence")
	}
}
