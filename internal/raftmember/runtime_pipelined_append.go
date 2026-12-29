package raftmember

import (
	"errors"
	"math"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftstore"
	pb "go.etcd.io/raft/v3/raftpb"
)

func signalPipelinedEdge(edge chan struct{}) {
	select {
	case edge <- struct{}{}:
	default:
	}
}

func (p *pipelinedRuntime) notifyOwner() {
	if wake := p.wake.Load(); wake != nil && wake.fn != nil {
		wake.fn()
	}
}

func (p *pipelinedRuntime) publishAppendResult(result pipelinedAppendResult) bool {
	for !p.appendDone.push(result) {
		select {
		case <-p.stop:
			return false
		case <-p.resultSpace:
		}
	}
	p.notifyOwner()
	return true
}

func fillPersistBatches(dst []raftmodel.PersistBatch, works []pipelinedAppendWork) []raftmodel.PersistBatch {
	for i := range works {
		dst[i] = works[i].batch
	}
	return dst[:len(works)]
}

func (p *pipelinedRuntime) runAppendWorker() {
	defer close(p.done)
	var active pipelinedAppendResult
	var batches [raftstore.MaxPersistGroupBatches]raftmodel.PersistBatch
	for {
		if active.count == 0 {
			first, ok := p.appendWork.pop()
			if !ok {
				select {
				case <-p.stop:
					return
				case <-p.workerWake:
					continue
				}
			}
			active.works[0] = first
			active.count = 1
			for int(active.count) < len(active.works) {
				work, available := p.appendWork.pop()
				if !available {
					break
				}
				active.works[active.count] = work
				active.count++
			}
		} else {
			if !p.retryRequest.Swap(false) {
				select {
				case <-p.stop:
					return
				case <-p.workerWake:
					continue
				}
			}
		}

		for p.persistHold.Load() {
			// Clearing the hold always signals workerWake afterwards, so a
			// release between the load and the select is never lost.
			select {
			case <-p.stop:
				return
			case <-p.workerWake:
			}
		}
		if hook := p.beforePersist.Load(); hook != nil {
			(*hook)()
		}
		active.err = p.runtime.wal.PersistGroup(fillPersistBatches(batches[:], active.works[:active.count]))
		clear(batches[:active.count])
		if !p.publishAppendResult(active) {
			return
		}
		if active.err == nil {
			active = pipelinedAppendResult{}
		}
	}
}

func (p *pipelinedRuntime) stopAppendWorker() {
	if p == nil {
		return
	}
	if p.runtime.nodePersistence != nil {
		if p.nodeSubmission {
			_, _ = p.runtime.nodePersistence.Wait()
			p.nodeSubmission = false
		}
		return
	}
	p.stopOnce.Do(func() { close(p.stop) })
	<-p.done
	// No append can reach the store after the worker stops; return whatever
	// the owner had not consumed.
	p.releaseReservation(p.reserved)
}

// releaseReservation returns one completed (or abandoned) append's WAL
// reservation. The store has already published the durable usage of a
// completed append, so releasing afterwards never undercounts.
func (p *pipelinedRuntime) releaseReservation(reservation raftstore.ReadyReservation) {
	p.runtime.wal.ReleaseReadyReservation(reservation)
	p.reserved = p.reserved.Sub(reservation)
}

func (p *pipelinedRuntime) enqueueAppend(message *pb.Message) error {
	if message == nil || p.appendOutstanding >= pipelinedAppendCapacity {
		return p.runtime.fail(errors.New("raftmember: pipelined append lane capacity violated"))
	}
	if p.appendReadyID == math.MaxUint64 {
		return p.runtime.fail(errors.New("raftmember: pipelined append Ready ID exhausted"))
	}
	p.appendReadyID++
	var hard *pb.HardState
	mustSync := len(message.GetEntries()) != 0
	if message.Term != nil {
		hard = &pb.HardState{Term: message.Term, Vote: message.Vote, Commit: message.Commit}
		mustSync = mustSync || message.GetTerm() != p.appendTerm || message.GetVote() != p.appendVote
		p.appendTerm, p.appendVote, p.appendCommit = message.GetTerm(), message.GetVote(), message.GetCommit()
	}
	if mustSync || message.GetSnapshot() != nil {
		p.lastDurableAppendReadyID = p.appendReadyID
	}
	earlyResponses := 0
	for _, response := range message.GetResponses() {
		if response.GetType() != pb.MsgApp || response.GetFrom() != p.runtime.identity.MemberID ||
			response.GetTo() == p.runtime.identity.MemberID || response.GetTerm() != p.durableTerm {
			break
		}
		if !p.directQueue.push(response) {
			return p.runtime.fail(errors.New("raftmember: early replication ring overflow"))
		}
		earlyResponses++
	}
	work := pipelinedAppendWork{message: message, batch: raftmodel.PersistBatch{
		NodeIncarnation: p.runtime.identity.NodeIncarnation,
		ReadyID:         p.appendReadyID, HardState: hard, Entries: message.GetEntries(),
		Snapshot: message.GetSnapshot(), MustSync: mustSync, TransferOwnership: true,
	}, earlyResponses: uint16(earlyResponses)}
	if p.runtime.nodePersistence == nil {
		reservation, err := p.runtime.wal.ReserveCapturedReady(work.batch)
		if err != nil {
			return p.runtime.fail(err)
		}
		work.reservation = reservation
		p.reserved = p.reserved.Add(reservation)
	}
	if !p.appendWork.push(work) {
		return p.runtime.fail(errors.New("raftmember: pipelined append ring overflow"))
	}
	p.runtime.traceAppendStage("submit", work.batch)
	p.appendOutstanding++
	if p.runtime.nodePersistence == nil {
		signalPipelinedEdge(p.workerWake)
		return nil
	}
	return p.submitNextNodeAppend()
}

func (p *pipelinedRuntime) submitNodeSeries(
	works *[raftstore.MaxPersistGroupBatches]pipelinedAppendWork,
	count int,
) error {
	if p.nodeSubmission || p.runtime.nodePersistence == nil {
		return nil
	}
	if works == nil || count <= 0 || count > len(works) {
		return p.runtime.fail(errors.New("raftmember: invalid node append series"))
	}
	var batches [raftstore.MaxPersistGroupBatches]raftmodel.PersistBatch
	if _, err := p.runtime.nodePersistence.SubmitSeries(fillPersistBatches(batches[:], works[:count])); err != nil {
		return err
	}
	copy(p.nodeWorks[:count], works[:count])
	clear(p.nodeWorks[count:])
	p.nodeWorkCount = uint8(count)
	p.nodeSubmission = true
	return nil
}

func (p *pipelinedRuntime) submitNextNodeAppend() error {
	if p.runtime.nodePersistence == nil || p.nodeSubmission || p.appendRetry {
		return nil
	}
	var works [raftstore.MaxPersistGroupBatches]pipelinedAppendWork
	count := p.appendWork.copyPrefix(&works)
	if count == 0 {
		return nil
	}
	firstReadyID := works[0].batch.ReadyID
	for index := 1; index < count; index++ {
		if firstReadyID > math.MaxUint64-uint64(index) ||
			works[index].batch.ReadyID != firstReadyID+uint64(index) {
			return p.runtime.fail(errors.New("raftmember: unordered node append series"))
		}
	}
	for candidate := count; candidate > 0; candidate-- {
		if err := p.submitNodeSeries(&works, candidate); err != nil {
			if errors.Is(err, raftstore.ErrSubmissionBackpressure) {
				return nil
			}
			// A bounded multi-Ready envelope can be unsupported even when a
			// proper prefix is independently valid (for example, a snapshot or
			// a conservative aggregate admission bound). Shrink only deterministic
			// series-shape failures; the singleton result remains authoritative.
			if candidate > 1 && (errors.Is(err, raftstore.ErrInvalid) ||
				errors.Is(err, raftstore.ErrBounds) ||
				errors.Is(err, raftstore.ErrUnsupportedSnapshot)) {
				continue
			}
			return p.runtime.fail(err)
		}
		if !p.appendWork.popN(candidate) {
			return p.runtime.fail(errors.New("raftmember: node append queue lost submitted series"))
		}
		return nil
	}
	return p.runtime.fail(errors.New("raftmember: node append series has no admissible prefix"))
}

func (p *pipelinedRuntime) requestAppendRetry() error {
	if p.runtime.nodePersistence != nil {
		if p.nodeSubmission || p.nodeWorkCount == 0 || p.nodeWorks[0].message == nil {
			return p.runtime.fail(errors.New("raftmember: invalid node append retry state"))
		}
		if err := p.submitNodeSeries(&p.nodeWorks, int(p.nodeWorkCount)); err != nil {
			return err
		}
		p.appendRetry = false
		return nil
	}
	p.appendRetry = false
	p.retryRequest.Store(true)
	signalPipelinedEdge(p.workerWake)
	return nil
}

func (p *pipelinedRuntime) consumeAppendResult() (DriveResult, bool, error) {
	var result pipelinedAppendResult
	if p.runtime.nodePersistence != nil {
		if !p.nodeSubmission {
			return DriveResult{}, false, nil
		}
		_, done, err := p.runtime.nodePersistence.Poll()
		if !done {
			return DriveResult{}, false, nil
		}
		if p.nodeWorkCount == 0 || int(p.nodeWorkCount) > len(result.works) {
			return DriveResult{}, true, p.runtime.fail(errors.New("raftmember: invalid node append completion"))
		}
		copy(result.works[:p.nodeWorkCount], p.nodeWorks[:p.nodeWorkCount])
		result.count, result.err = p.nodeWorkCount, err
		p.nodeSubmission = false
	} else {
		var ok bool
		result, ok = p.appendDone.pop()
		if !ok {
			return DriveResult{}, false, nil
		}
		signalPipelinedEdge(p.resultSpace)
	}
	if result.count == 0 || int(result.count) > p.appendOutstanding {
		return DriveResult{}, true, p.runtime.fail(errors.New("raftmember: invalid pipelined append completion"))
	}
	firstReadyID := result.works[0].batch.ReadyID
	if p.appendProcessedID == math.MaxUint64 || firstReadyID != p.appendProcessedID+1 {
		return DriveResult{}, true, p.runtime.fail(errors.New("raftmember: pipelined append completion skipped Ready"))
	}
	lastReadyID := result.works[result.count-1].batch.ReadyID
	for index := 0; index < int(result.count); index++ {
		if result.works[index].batch.ReadyID != firstReadyID+uint64(index) {
			return DriveResult{}, true, p.runtime.fail(errors.New("raftmember: unordered pipelined append completion"))
		}
	}
	if result.err != nil {
		if deterministicPersistFailure(result.err) || p.runtime.nodePersistence != nil && errors.Is(result.err, raftstore.ErrPersistenceUnknown) {
			return DriveResult{}, true, p.runtime.fail(result.err)
		}
		p.appendRetry = true
		p.appendRetryReadyID = firstReadyID
		return DriveResult{}, true, result.err
	}
	groupSynced := false
	for index := 0; index < int(result.count); index++ {
		groupSynced = groupSynced || result.works[index].batch.MustSync
	}
	if groupSynced {
		for index := 0; index < int(result.count); index++ {
			hard := result.works[index].batch.HardState
			if hard != nil {
				p.durableTerm, p.durableVote = hard.GetTerm(), hard.GetVote()
			}
		}
	}
	for index := 0; index < int(result.count); index++ {
		p.releaseReservation(result.works[index].reservation)
		p.runtime.traceAppendStage("complete", result.works[index].batch)
		if !p.appendCompleted.push(pipelinedAppendCompletion{
			message: result.works[index].message, responseIndex: result.works[index].earlyResponses,
		}) {
			return DriveResult{}, true, p.runtime.fail(errors.New("raftmember: append completion ring overflow"))
		}
	}
	p.appendOutstanding -= int(result.count)
	p.appendProcessedID = lastReadyID
	p.appendRetryReadyID = 0
	if p.runtime.nodePersistence != nil {
		clear(p.nodeWorks[:p.nodeWorkCount])
		p.nodeWorkCount = 0
		if err := p.submitNextNodeAppend(); err != nil {
			return DriveResult{}, true, err
		}
	}
	return DriveResult{Kind: DrivePersisted, ReadyID: lastReadyID}, true, nil
}
