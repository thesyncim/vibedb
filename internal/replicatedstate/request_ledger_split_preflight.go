package replicatedstate

import (
	"context"

	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/store/durable"
)

// ValidateLedgerSplitTarget checks one fresh or interrupted private successor before the
// controller retires the source. It grants no right to serve. Bootstrap
// repeats the capacity and binding checks against the final frozen cut.
func (m *Machine) ValidateLedgerSplitTarget(binding Binding, image RequestLedgerSplitImage, journal *RequestLedgerSplitJournal, lhs, rhs *durable.Table) (durable.StoreLineage, error) {
	var zero durable.StoreLineage
	if m == nil || !journal.valid(lhs, rhs) || !image.validHalf() || (binding != journal.Left && binding != journal.Right) {
		return zero, ErrWrongBinding
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := m.checkUsable(); err != nil && err != ErrLedgerImportPending {
		return zero, err
	}
	if !m.initialized || m.state.Binding != binding || m.state.Applied != 1 || m.state.LastKind != RecordStaticSnapshot ||
		!m.ledgerStageEligible(binding) || m.checkpointGroup == nil || !m.checkpointGroup.IsWALBacked() ||
		m.options.RequestLedgerRange != image.Child || m.state.RequestLedgerRows != 0 {
		return zero, ErrWrongBinding
	}
	for _, member := range m.members {
		if member.Table == lhs || member.Table == rhs || member.Table == journal.Table {
			return zero, ErrWrongBinding
		}
	}
	if !m.ledgerImageFits(image) {
		return zero, ErrInvalidOptions
	}
	id := m.system.Table.StoreLineage()
	if id == zero {
		return zero, ErrWrongBinding
	}
	return id, nil
}

func (m *Machine) ledgerStageEligible(binding Binding) bool {
	s := m.routeGate.Status()
	return s == (routegate.Status{Epoch: 1}) || (ledgerImportActive(s) && s.Drain.Binding == routegate.Binding(SplitCaptureBindingDigest(binding)))
}

// PreStageRequestLedgerSplit copies one child before the permanent source
// freeze. Its active import gate blocks ordinary opening and all serving.
// Only BootstrapRequestLedgerSplit may publish the final release receipt.
func (m *Machine) PreStageRequestLedgerSplit(ctx context.Context, source *Machine, j *RequestLedgerSplitJournal, lhs, rhs *durable.Table, scratch *RequestLedgerSplitScratch) error {
	if m == nil || source == nil || m == source {
		return ErrWrongBinding
	}
	pair, err := source.recoverLedgerSplit(ctx, j, lhs, rhs, scratch, splitPrivateCopy)
	if err != nil {
		return err
	}
	_, err = m.importLedgerSplit(ctx, pair, routegate.DrainRecord{}, j, lhs, rhs, &ledgerReleaseWorkspace{scratch: scratch}, true)
	return err
}

// Account for the imported clients' prepaid ACKs as well as materialized rows.
func (m *Machine) ledgerImageFits(image RequestLedgerSplitImage) bool {
	capacity, cleanup := m.options.RequestLedgerCapacityBytes, m.options.RequestLedgerCleanupReserveBytes
	return capacity > cleanup && image.ResidentBytes <= capacity-cleanup && image.ReservedBytes <= capacity-cleanup-image.ResidentBytes
}
