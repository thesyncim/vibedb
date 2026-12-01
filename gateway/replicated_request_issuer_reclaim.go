package gateway

import (
	"context"
	"errors"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

// DurableIssuerLaneStatus is the ledger's admission and reclamation frontier
// for one issuer lane. Found is false while the lane has no high-water row:
// nothing was ever admitted on it.
type DurableIssuerLaneStatus struct {
	Found             bool
	AdmittedSequence  uint64
	HighwaterSequence uint64
	Applied           uint64
}

// IssuerLaneStatus reads key's issuer lane through one linearizable status
// read. key's request and sequence components only authenticate the lane.
func (service *DurableRequestService) IssuerLaneStatus(
	ctx context.Context,
	key requestledger.RequestKey,
) (DurableIssuerLaneStatus, error) {
	if service == nil || ctx == nil || !key.Valid() || key.IssuerEpoch == 0 {
		return DurableIssuerLaneStatus{}, ErrDurableRequest
	}
	home, err := service.home(DurableRequestLedgerKey{RequestKey: key})
	if err != nil {
		return DurableIssuerLaneStatus{}, err
	}
	row, err := service.ledger.ReadRow(ctx, home, DurableRequestLifecycleRead{
		Key: key, Kind: replicatedstate.RequestLedgerReadIssuerStatus, MinimumApplied: 1,
	})
	if err != nil {
		return DurableIssuerLaneStatus{}, err
	}
	if !row.Found {
		return DurableIssuerLaneStatus{Applied: row.Applied}, nil
	}
	identity, err := requestledger.IssuerIdentityFor(key)
	if err != nil || row.Kind != replicatedstate.RequestLedgerReadIssuerStatus ||
		row.IssuerStatus.Highwater.Identity != identity || row.IssuerStatus.Highwater.Home != home.Point {
		return DurableIssuerLaneStatus{}, errors.Join(err, ErrDurableRequestConflict)
	}
	return DurableIssuerLaneStatus{
		Found:             true,
		AdmittedSequence:  row.IssuerStatus.Highwater.AdmittedSequence,
		HighwaterSequence: row.IssuerStatus.Highwater.HighwaterSequence,
		Applied:           row.Applied,
	}, nil
}

// DurableIssuerLaneReclaim reports one reclamation pass over an issuer lane.
type DurableIssuerLaneReclaim struct {
	// Status is the lane after the pass.
	Status DurableIssuerLaneStatus
	// Acknowledged counts terminals this pass acknowledged for the issuer.
	Acknowledged int
	// Advances counts high-water advances, each of which deleted one
	// sequence row and one ACK tombstone.
	Advances uint32
	// Waiting is set when the next unreclaimed sequence is a request that
	// has not reached its terminal, or whose COMMIT is still running here;
	// any gateway's recovery driver finishes it, and a later pass continues
	// from there. Pin is that request's key.
	Waiting bool
	Pin     requestledger.RequestKey
	// BeyondPin counts terminals past the pin this pass acknowledged and
	// collected: only their sequence row and ACK tombstone remain until
	// the high-water reaches them.
	BeyondPin int
	// BeyondNext is where the next pass behind the same pin continues its
	// walk past the pin; the caller passes it back as beyond.
	BeyondNext uint64
}

// ReclaimIssuerLane returns an issuer lane's ledger residue to its lane row.
// The lane's own issuer calls it: every sequence at or below the lane's
// admission frontier is one it will never ask about again. For each sequence
// past the high-water it acknowledges a terminal the issuer never
// acknowledged (the terminal row carries the raw ACK capability), finishes a
// collection an earlier ACK left incomplete, and then advances the
// high-water, which deletes the sequence row and the ACK tombstone. keyFor
// reconstructs the issuer's exact request key of a sequence. A sequence
// whose request is not terminal stops the pass.
//
// A request whose COMMIT is still running in this process (live reports it,
// or this service is driving it) also stops the pass: its client is owed the
// terminal's outcome, and acknowledging it first would retire the terminal
// the client is about to read.
//
// While the high-water is pinned, a pass walks the sequences past the pin
// from beyond (the previous pass's BeyondNext; zero starts right after the
// pin) and wraps, so a tail longer than one pass's budget is covered across
// passes instead of re-reading its first sequences every time.
//
// The caller must hold the lane exclusively: a concurrent Create on the same
// lane changes the high-water revision the advance compares against.
func (service *DurableRequestService) ReclaimIssuerLane(
	ctx context.Context,
	keyFor func(sequence uint64) requestledger.RequestKey,
	live func(requestledger.RequestKey) bool,
	maxSteps uint32,
	beyond uint64,
) (DurableIssuerLaneReclaim, error) {
	var out DurableIssuerLaneReclaim
	if service == nil || ctx == nil || keyFor == nil || maxSteps == 0 ||
		maxSteps > MaxDurableIssuerHighwaterAdvances {
		return out, ErrDurableRequest
	}
	witness := keyFor(1)
	if !witness.Valid() || witness.IssuerEpoch == 0 {
		return out, ErrDurableRequest
	}
	home, err := service.home(DurableRequestLedgerKey{RequestKey: witness})
	if err != nil {
		return out, err
	}
	collector, err := NewDurableIssuerHighwaterCollector(service.ledger)
	if err != nil {
		return out, err
	}
	for step := uint32(0); step < maxSteps; step++ {
		status, err := service.IssuerLaneStatus(ctx, witness)
		out.Status = status
		if err != nil || !status.Found || status.HighwaterSequence >= status.AdmittedSequence {
			return out, err
		}
		next := status.HighwaterSequence + 1
		key := keyFor(next)
		if key.IssuerSequence != next || !key.Valid() {
			return out, ErrDurableRequestConflict
		}
		if (live != nil && live(key)) || service.inflight.contains(key) {
			out.Waiting, out.Pin = true, key
			out.BeyondPin, out.BeyondNext, err = service.settleBeyondPin(ctx, home, keyFor, live, next+1,
				status.AdmittedSequence, beyond, maxSteps-step)
			return out, err
		}
		head, ack, applied, err := service.openHead(ctx, home, key, status.Applied)
		if err != nil {
			return out, err
		}
		switch {
		case ack.Revision != 0 && ack.GCPhase == requestledger.AckGCComplete:
			collected, collectErr := collector.Collect(ctx, DurableIssuerHighwaterCollectPlan{
				Home: home, Key: key, MaxAdvances: maxSteps - step,
			})
			out.Advances += collected.Advances
			if collectErr != nil {
				return out, collectErr
			}
			if collected.Advances == 0 {
				// The status read and the collector disagree about the next
				// sequence; let the next pass re-read it.
				out.Status, err = service.IssuerLaneStatus(ctx, witness)
				return out, err
			}
			step += collected.Advances - 1
		case ack.Revision != 0:
			if _, err := service.acks.CollectAcknowledged(ctx, home, key); err != nil {
				return out, err
			}
			if err := service.retireAcknowledged(ctx, home, key); err != nil {
				return out, err
			}
		case head.Revision == 0:
			// The sequence row exists, so its head does: a missing head is
			// not this issuer's request.
			return out, ErrDurableRequestConflict
		case head.Phase != requestledger.PhaseTerminal:
			// The pin is an unfinished request: ask this gateway's recovery
			// driver for a pass on its ledger home.
			service.recovery.demand(home.Identity)
			out.Waiting, out.Pin = true, key
			out.BeyondPin, out.BeyondNext, err = service.settleBeyondPin(ctx, home, keyFor, live, next+1,
				status.AdmittedSequence, beyond, maxSteps-step)
			return out, err
		default:
			terminal, _, err := service.readTerminal(ctx, home, key, applied)
			if err != nil {
				return out, err
			}
			ledgerKey := DurableRequestLedgerKey{RequestKey: key, Digest: replication.Digest(head.RequestDigest)}
			if _, err := service.Acknowledge(ctx, ledgerKey, terminal.Revision,
				replication.Digest(terminal.ResultDigest), DurableRequestAckToken(terminal.AckToken)); err != nil {
				return out, err
			}
			out.Acknowledged++
		}
	}
	out.Status, err = service.IssuerLaneStatus(ctx, witness)
	return out, err
}

// settleBeyondPin acknowledges and collects the terminal requests of
// sequences first..last that a pinned high-water cannot reach yet, within
// budget ledger steps. It starts at from (first when from is outside the
// range), wraps to first after last, and returns where the next pass
// continues. The high-water stays contiguous: it is the lane's one
// replay witness ("every sequence at or below it is retired"), so it cannot
// pass the pinned request, and each sequence row above it stays as the proof
// that its sequence was admitted. What a collection frees is the request's
// body (head, plan pages, pending and continuation, terminal and result),
// leaving the 393-byte sequence row and the 706-byte ACK tombstone until the
// high-water advances over them.
func (service *DurableRequestService) settleBeyondPin(
	ctx context.Context,
	home DurableRequestLedgerHome,
	keyFor func(uint64) requestledger.RequestKey,
	live func(requestledger.RequestKey) bool,
	first, last, from uint64,
	budget uint32,
) (int, uint64, error) {
	settled := 0
	next, err := walkBeyondPin(first, last, from, budget, func(sequence uint64) error {
		key := keyFor(sequence)
		if !key.Valid() || (live != nil && live(key)) || service.inflight.contains(key) {
			return nil
		}
		head, ack, applied, err := service.openHead(ctx, home, key, 1)
		if err != nil {
			return err
		}
		switch {
		case ack.Revision != 0 && ack.GCPhase == requestledger.AckGCComplete:
		case ack.Revision != 0:
			if _, err := service.acks.CollectAcknowledged(ctx, home, key); err != nil {
				return err
			}
			if err := service.retireAcknowledged(ctx, home, key); err != nil {
				return err
			}
			settled++
		case head.Revision == 0 || head.Phase != requestledger.PhaseTerminal:
		default:
			terminal, _, err := service.readTerminal(ctx, home, key, applied)
			if err != nil {
				return err
			}
			ledgerKey := DurableRequestLedgerKey{RequestKey: key, Digest: replication.Digest(head.RequestDigest)}
			if _, err := service.Acknowledge(ctx, ledgerKey, terminal.Revision,
				replication.Digest(terminal.ResultDigest), DurableRequestAckToken(terminal.AckToken)); err != nil {
				return err
			}
			settled++
		}
		return nil
	})
	return settled, next, err
}

// walkBeyondPin visits at most budget sequences of first..last, each at most
// once, starting at from (first when from is outside the range) and wrapping
// to first after last. It returns the sequence the next walk starts at: the
// one after the last visited, or the failed one when visit fails.
func walkBeyondPin(first, last, from uint64, budget uint32, visit func(uint64) error) (uint64, error) {
	if first > last {
		return first, nil
	}
	if from < first || from > last {
		from = first
	}
	sequence := from
	for visited := uint64(0); visited <= last-first && budget > 0; visited++ {
		budget--
		if err := visit(sequence); err != nil {
			return sequence, err
		}
		if sequence == last {
			sequence = first
		} else {
			sequence++
		}
	}
	return sequence, nil
}

// retireAcknowledged releases the execution pin of an acknowledged request,
// as Acknowledge does after a collection it ran itself.
func (service *DurableRequestService) retireAcknowledged(
	ctx context.Context, home DurableRequestLedgerHome, key requestledger.RequestKey,
) error {
	retirer, ok := service.pins.(DurableRequestExecutionPinAckRetirer)
	if !ok {
		return nil
	}
	_, ack, _, err := service.openHead(ctx, home, key, 1)
	if err != nil {
		return err
	}
	if ack.Revision == 0 {
		return ErrDurableRequestUnresolved
	}
	if err := retirer.RetireAcknowledged(ctx, home, ack); err != nil {
		return errors.Join(err, ErrDurableRequestUnresolved)
	}
	return nil
}
