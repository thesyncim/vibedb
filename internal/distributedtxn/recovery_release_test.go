package distributedtxn

import (
	"context"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
)

type racingReleaseStore struct {
	*MemoryDecisionStore
	*clockVoteStore
	rec          DecisionRecord
	marked, fail bool
	observed     hlc.Timestamp
}

func (s *racingReleaseStore) GetDecision(context.Context, uint64) (DecisionRecord, bool, error) {
	return s.rec, true, nil
}
func (s *racingReleaseStore) PutDecision(context.Context, DecisionRecord) error {
	s.rec.Status = TxnDecisionCommitted
	s.rec.CommitTS = hlc.Timestamp{WallTime: 42}
	return ErrDecisionConflict
}
func (s *racingReleaseStore) MarkDecisionResolved(context.Context, uint64) error {
	s.marked = true
	return nil
}
func (s *racingReleaseStore) ResolveIntent(_ context.Context, groupID, id uint64, ts hlc.Timestamp, commit bool) error {
	if groupID == 2 {
		if !commit || id != 7 {
			return ErrCommitOutcomeUnknown
		}
		s.observed = ts
		if s.fail {
			return context.Canceled
		}
	}
	return nil
}

func TestRecoveryReleaseUsesWinningDecision(t *testing.T) {
	for _, shared := range []bool{false, true} {
		for _, fail := range []bool{false, true} {
			c, _, _, _ := newTestCoordinator(t, nil, 0, IsolationSerializable)
			s := &racingReleaseStore{rec: DecisionRecord{TxnID: 7, Status: TxnDecisionPending, CommitTS: hlc.Timestamp{WallTime: 1}, Participants: []uint64{1}, SharedClock: shared}, fail: fail, observed: hlc.Timestamp{WallTime: -1}}
			c.cfg.Decisions = s
			c.cfg.Participants = s
			c.cfg.PendingTxnTTL = time.Nanosecond
			ok, err := c.resolveConflictingIntent(t.Context(), 2, 7, hlc.Timestamp{WallTime: 2}, 0, false)
			want := hlc.Timestamp{}
			if shared {
				want.WallTime = 42
			}
			if s.observed != want || s.marked == fail || ok == fail || (fail && err != context.Canceled) || (!fail && err != nil) {
				t.Fatalf("shared=%t fail=%t ts=%v marked=%t ok=%t err=%v", shared, fail, s.observed, s.marked, ok, err)
			}
		}
	}
}

func BenchmarkRecoveryRelease(b *testing.B) {
	s := &racingReleaseStore{rec: DecisionRecord{TxnID: 7, Status: TxnDecisionCommitted, CommitTS: hlc.Timestamp{WallTime: 42}, Participants: []uint64{1}, SharedClock: true}}
	c := InteractiveCoordinator{cfg: InteractiveConfig{Decisions: s, Participants: s}}
	observed := observedIntent{group: 2}
	b.ReportAllocs()
	for b.Loop() {
		if err := c.resolveDecision(b.Context(), s.rec, &observed); err != nil {
			b.Fatal(err)
		}
	}
}
