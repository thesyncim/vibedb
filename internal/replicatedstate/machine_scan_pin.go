package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replication"
)

type scannedExecutionPin struct {
	record     executionpin.Record
	digest     [sha256.Size]byte
	activeSeen bool
}

// checkExecutionPinHolders cross-checks the session headers and pin records
// one open scan collected, without reading the image again. A held
// execution session (one that dropped its lapse deadline) is named, at its
// epoch, by exactly one pin record, and a pin record whose holder session
// exists at the recorded epoch must name a held session. An applied pin slot's
// completion is rebuilt from the live record of the pin its session holds,
// so a held session without that record would poison the machine when a
// retry looks the slot up.
func checkExecutionPinHolders(
	sessions map[[sha256.Size]byte]scannedSession,
	pins map[executionpin.PinID]*scannedExecutionPin,
) error {
	held := func(summary scannedSession) bool {
		return summary.authorityClass == replication.CommandAuthorityExecutionSession &&
			summary.leaseDeadline == executionSessionHeldDeadline
	}
	var named map[[sha256.Size]byte]struct{}
	for _, pin := range pins {
		holder := [sha256.Size]byte(pin.record.HolderSession)
		if holder == ([sha256.Size]byte{}) {
			continue
		}
		summary, ok := sessions[holder]
		if !ok || summary.epoch != pin.record.HolderEpoch {
			continue
		}
		if !held(summary) {
			return fmt.Errorf("%w: pin record names a session that holds no pin", ErrExecutionPinStateCorrupt)
		}
		if named == nil {
			named = make(map[[sha256.Size]byte]struct{}, len(pins))
		}
		if _, duplicate := named[holder]; duplicate {
			return fmt.Errorf("%w: two pin records name one holder session", ErrExecutionPinStateCorrupt)
		}
		named[holder] = struct{}{}
	}
	for digest, summary := range sessions {
		if !held(summary) {
			continue
		}
		if _, ok := named[digest]; !ok {
			return fmt.Errorf("%w: held execution session without its pin record", ErrExecutionPinStateCorrupt)
		}
	}
	return nil
}

type executionPinImageScanner struct {
	records       map[executionpin.PinID]*scannedExecutionPin
	active        uint64
	residentBytes uint64
}

func (p *executionPinImageScanner) observeRecord(state *State, key, value []byte) error {
	record, openErr := executionpin.OpenRecord(value)
	want := executionPinRecordStorageKey(record.PinID)
	// A pin record lives only while its pin is held: the terminal
	// entry that releases it deletes it.
	if openErr != nil || !bytes.Equal(key, want[:]) || record.Status != executionpin.StatusActive ||
		record.LastApplied > state.Applied || record.AcquireApplied > state.Applied ||
		record.LeaseApplied > state.Applied || record.TerminalApplied > state.Applied ||
		uint64(len(p.records)) >= state.ExecutionPinRecordCount {
		return errors.Join(openErr, ErrExecutionPinStateCorrupt)
	}

	p.residentBytes += uint64(len(key) + len(value))
	if _, duplicate := p.records[record.PinID]; duplicate {
		return ErrExecutionPinStateCorrupt
	}
	p.records[record.PinID] = &scannedExecutionPin{
		record: record, digest: sha256.Sum256(value),
	}
	return nil
}

func (p *executionPinImageScanner) observeActive(key, value []byte) error {
	if len(value) != executionPinActiveValueBytes {
		return ErrExecutionPinStateCorrupt
	}
	var pin executionpin.PinID
	copy(pin[:], key[executionPinActiveStorageKeyBytes-len(pin):])
	summary := p.records[pin]
	if summary == nil || summary.activeSeen {
		return ErrExecutionPinStateCorrupt
	}
	want := executionPinActiveStorageKey(summary.record)
	if !bytes.Equal(key, want[:]) || !bytes.Equal(value, summary.digest[:]) {
		return ErrExecutionPinStateCorrupt
	}
	summary.activeSeen = true
	p.active++
	p.residentBytes += uint64(len(key) + len(value))
	return nil
}

func (p *executionPinImageScanner) finish(state *State) error {
	if uint64(len(p.records)) != state.ExecutionPinRecordCount ||
		p.active != state.ActiveExecutionPinCount ||
		p.residentBytes != state.ExecutionPinResidentBytes ||
		uint64(len(p.records)) != state.ActiveExecutionPinCount {
		return fmt.Errorf("%w: execution-pin image accounting", ErrExecutionPinStateCorrupt)
	}
	for _, summary := range p.records {
		if !summary.activeSeen {
			return fmt.Errorf("%w: missing active-scope row", ErrExecutionPinStateCorrupt)
		}
	}
	return nil
}
