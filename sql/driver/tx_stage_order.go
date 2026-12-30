package driver

import "github.com/thesyncim/vibedb-ext/txspill"

const (
	txStageSortRecordBytes = txspill.StageSortRecordBytes
	txStageSortRun         = txspill.StageSortRun
	txStageOrderChunk      = txspill.StageOrderChunk
)

type (
	txSortRecord  = txspill.SortRecord
	txStageSource = txspill.StageSource
)

var keyPrefix = txspill.KeyPrefix

// orderStageTable builds st's sorted apply order via txspill.OrderSet.
func (s *txStage) orderStageTable(st *txStageTable) error {
	res, err := txspill.OrderSet(s.sp, st.set, s.punch)
	st.order = res.Order
	st.ordered = res.Ordered
	s.punch = res.Punch
	return err
}

// orderAt returns the entry ordinal at sorted position p.
func (st *txStageTable) orderAt(p uint64) uint64 {
	return txspill.OrderAt(st.order, st.ordered, p)
}

type driverStageSource struct {
	txspill.StageSource
	prevalidated bool
}

func (s *driverStageSource) PrevalidatedCanonical() bool {
	return s.prevalidated
}

// applyIngestTable applies table ti bottom-up in key order, one fence per
// txStageFenceBytes of rows.
func (s *txStage) applyIngestTable(ti uint64) error {
	st := &s.tables[ti]
	collection := st.table.collection
	src := &driverStageSource{
		StageSource: txspill.StageSource{
			Set:     st.set,
			Order:   st.order,
			Ordered: st.ordered,
			Limit:   txStageFenceBytes,
		},
		prevalidated: st.prevalidated,
	}
	if s.mark.table == ti && s.mark.pass == st.finalPass() {
		src.SetPos(s.mark.ordinal)
	}
	for src.Pos() < st.set.Count() {
		src.ResetBytes()
		if _, err := collection.IngestSorted(src); err != nil {
			return err
		}
		if stagedChunkAppliedHook != nil {
			if err := stagedChunkAppliedHook(); err != nil {
				return err
			}
		}
		if collection.RedoOwned() {
			if err := collection.CheckpointRedoOwned(); err != nil {
				return err
			}
		}
		if src.Pos() >= st.set.Count() {
			break
		}
		if err := s.fence(txStageMark{ti, st.finalPass(), src.Pos()}); err != nil {
			return err
		}
	}
	if collection.RedoOwned() {
		if err := collection.EndRedoOwned(); err != nil {
			return err
		}
	}
	return s.fence(txStageMark{ti + 1, 0, 0})
}
