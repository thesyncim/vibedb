package replicatedstate

import (
	"crypto/sha256"
	"encoding/hex"
	"math"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
)

// pagedReleasingControl is a paged target between release pages with every
// progress and size counter at its uint64 boundary.
func pagedReleasingControl(t testing.TB) TransactionControl {
	t.Helper()
	control := fencedTransactionTestControl(TransactionControl{
		ID: transactionCodecID(31), Role: distributedtxn.ReplicatedRoleTarget, Paged: true,
		State:         uint8(distributedtxn.TargetReleasing),
		Revision:      math.MaxUint64 - 1,
		PayloadKind:   distributedtxn.ReplicatedPayloadTargetStage,
		PayloadDigest: transactionCodecDigest(3), MutationDigest: transactionCodecDigest(3),
		CoordinatorGroup: replication.ID128{1}, CoordinatorShardIncarnation: replication.ID128{2},
		CoordinatorAllocation: 3, BucketBits: 8,
		IntentScopes: []distributedtxn.IntentScope{{Start: 0, End: 256}},
		PayloadCount: math.MaxUint64, PayloadBytes: math.MaxUint64,
		PagesStaged: math.MaxUint64, PagesReleased: math.MaxUint64 - 1,
		ResidentMutationBytes: math.MaxUint64 / 4, ResidentIntentBytes: math.MaxUint64 / 4,
		PrepareResultCode:    ResultApplied,
		PrepareCommandDigest: replication.Digest(transactionCodecDigest(5)),
		PrepareTimestamp:     hlc.Timestamp{WallTime: 10},
		CommitTimestamp:      hlc.Timestamp{WallTime: 11},
		AffectedRows:         math.MaxInt64,
		LastOperation:        distributedtxn.ReplicatedApplyReleaseTargetPage,
		LastExpectedRevision: math.MaxUint64 - 2,
		LastCommandDigest:    replication.Digest(transactionCodecDigest(6)),
		LastResultCode:       ResultApplied, LastAppliedIndex: 9,
	})
	resident, err := transactionControlRecordResidentBytes(control)
	if err != nil {
		t.Fatal(err)
	}
	control.ResidentControlBytes = resident
	return control
}

func TestPagedControlCountersRoundTripAtUint64Bounds(t *testing.T) {
	control := pagedReleasingControl(t)
	encoded, err := AppendTransactionControl(nil, control)
	if err != nil {
		t.Fatal(err)
	}
	if uint64(transactionControlStorageKeyBytes+len(encoded)) != control.ResidentControlBytes {
		t.Fatalf("paged control charge = %d, encoded %d", control.ResidentControlBytes, len(encoded))
	}
	opened, err := OpenTransactionControl(encoded)
	if err != nil {
		t.Fatal(err)
	}
	got := opened.TransactionControl
	if !got.Paged || got.PagesStaged != math.MaxUint64 || got.PagesReleased != math.MaxUint64-1 ||
		got.PayloadCount != math.MaxUint64 || got.PayloadBytes != math.MaxUint64 ||
		got.State != uint8(distributedtxn.TargetReleasing) {
		t.Fatalf("paged control round trip = %+v", got)
	}
	// Counters whose uint64 sum overflows are corrupt, not wrapped.
	overflow := control
	overflow.ResidentMutationBytes = math.MaxUint64
	if _, err := AppendTransactionControl(nil, overflow); err == nil {
		t.Fatal("overflowing resident counters encoded")
	}
	released := control
	released.PagesReleased = math.MaxUint64
	released.PagesStaged = math.MaxUint64 - 1
	if _, err := AppendTransactionControl(nil, released); err == nil {
		t.Fatal("released past staged encoded")
	}
}

func TestPagedRelationRowAtLastPage(t *testing.T) {
	key, err := TransactionPagedRelationPayloadStorageKey(transactionCodecID(31), math.MaxUint64, 9)
	if err != nil {
		t.Fatal(err)
	}
	prefix := transactionPagedRelationPayloadPrefix(transactionCodecID(31), math.MaxUint64)
	if string(key[:len(prefix)]) != string(prefix[:]) {
		t.Fatal("last page key is outside its page prefix")
	}
}

// Golden digests freeze the paged control and relation row encodings.
func TestPagedRecordGolden(t *testing.T) {
	control, err := AppendTransactionControl(nil, pagedReleasingControl(t))
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(control)
	if got := hex.EncodeToString(digest[:]); got != pagedControlGolden {
		t.Fatalf("paged control golden = %s; update only for an intentional format change", got)
	}
}

const pagedControlGolden = "06130ee55543d7a18862a167c8b0088e6f6f4d958e51bff2d1886992ce92c6da"
