package durable

import "github.com/thesyncim/vibedb/pkg/storeio"

// enterPhysicalReadEpoch is the original one-pointer epoch entry for every
// lane that cannot publish a packed logical suffix. Keeping it separate makes
// the mature async/indexed/schema point-read instruction path pay no cut load,
// large view return, or extra pointer validation.
func (c *Table) enterPhysicalReadEpoch() (
	*fileStoreState, primaryRCUEpoch, bool,
) {
	state, err := c.readerFileState()
	if err != nil || state == nil {
		return nil, primaryRCUEpoch{}, false
	}
	if c.reusableFileState(state) {
		return c.pinReusableState()
	}
	epoch, ok := c.rcuEpochs.Enter(state.retentionGeneration())
	if !ok {
		return nil, primaryRCUEpoch{}, false
	}
	if c.rcuEpochs.Diverted() || c.visibleState.Load() != state {
		epoch.Exit()
		return nil, primaryRCUEpoch{}, false
	}
	return state, epoch, true
}

// Claim the lowest physical generation before sampling a reusable slot.
// A fence that already scanned this slot diverts us or has finished publication.
// Otherwise the active epoch prevents reuse until Exit. Raise its floor only
// to the checkpoint that owns the pages, even if the logical cut is newer.
func (c *Table) pinReusableState() (*fileStoreState, primaryRCUEpoch, bool) {
	epoch, ok := c.rcuEpochs.Enter(initialPublicationFloor)
	if !ok {
		return nil, primaryRCUEpoch{}, false
	}
	if !c.rcuEpochs.Diverted() {
		state, err := c.readerFileState()
		if err == nil && state != nil {
			if gen := state.retentionGeneration(); gen != 0 && gen < primaryRCUEpochActive {
				epoch.owner.slots[epoch.index].word.Store(primaryRCUEpochActive | gen)
				return state, epoch, true
			}
		}
	}
	epoch.Exit()
	return nil, primaryRCUEpoch{}, false
}

// enterReadEpoch is the direct-read fast path's entry: it selects the visible
// state and protects it with one cache-line-padded epoch slot instead of the
// snapshot-gate round trip plus a mutex-guarded generation lease that the slow
// path pays.
func (c *Table) enterReadEpoch() (
	fileLogicalView, primaryRCUEpoch, bool,
) {
	if !c.packedLogicalCutEnabled() {
		state, epoch, ok := c.enterPhysicalReadEpoch()
		if !ok {
			return fileLogicalView{}, primaryRCUEpoch{}, false
		}
		return fileLogicalView{
			state: state, generation: state.root.Generation,
			documentCount: state.root.DocumentCount,
		}, epoch, true
	}
	return c.enterPackedReadEpoch()
}

// enterPackedReadEpoch is enterReadEpoch after one outer active-certificate
// check. Avoiding repeated sticky-disable loads keeps the competitive packed
// point-read lane to the one cut load its semantics require.
func (c *Table) enterPackedReadEpoch() (
	fileLogicalView, primaryRCUEpoch, bool,
) {
	state, err := c.readerFileState()
	if err != nil || state == nil {
		return fileLogicalView{}, primaryRCUEpoch{}, false
	}
	// A reusable address needs a pin before sampling the physical fields.
	// Immutable states can use the sampled generation to claim their slot.
	var epoch primaryRCUEpoch
	var ok bool
	reusable := c.reusableFileState(state)
	if reusable {
		state, epoch, ok = c.pinReusableState()
		if !ok {
			return fileLogicalView{}, primaryRCUEpoch{}, false
		}
	}
	view, valid := state.logicalViewOfPacked(c.logicalCut.Load())
	if !valid {
		epoch.Exit()
		return fileLogicalView{}, primaryRCUEpoch{}, false
	}
	if !reusable {
		epoch, ok = c.rcuEpochs.Enter(view.retentionGeneration())
		if !ok {
			return fileLogicalView{}, primaryRCUEpoch{}, false
		}
	}
	// Order matters and mirrors the writer: a fence is raised before the
	// writer's slot scan, and a new state/cut is published before a reclaim scan.
	// Rechecking both publication words after the slot claim prevents a reader
	// from pinning a generation assembled from different fold boundaries.
	if c.rcuEpochs.Diverted() || c.visibleState.Load() != view.state ||
		c.logicalCut.Load() != view.cut {
		epoch.Exit()
		return fileLogicalView{}, primaryRCUEpoch{}, false
	}
	return view, epoch, true
}

// anyActiveReaders combines both reader registries for writer decisions that
// veto on any concurrent reader. Meaningful as an action veto only while the
// snapshot gate is write-held and a reader fence is raised: the gate freezes
// lease acquisition and the fence diverts new epoch entries, so the combined
// answer stays true until the fence drops.
func (c *Table) anyActiveReaders() bool {
	return c.leases.AnyActive() || c.readEpochs.AnyActive() || c.rcuEpochs.AnyActive()
}

type fileReaderSummary struct {
	snapshots uint64
	direct    uint64
	active    uint64
	minimum   uint64
}

// readerSummary combines all reader lifetime registries. Logical generation
// remains the age/reporting reference, while a packed direct reader contributes
// its older physical retention floor through the epoch stats.
func (c *Table) readerSummary(current uint64) fileReaderSummary {
	leases := c.leases.Stats(current)
	epochs := c.readEpochs.Stats(current)
	rcu := c.rcuEpochs.Stats(current)
	minimum := min(leases.MinimumGeneration, epochs.MinimumGeneration, rcu.MinimumGeneration)
	direct := epochs.Active + rcu.Active
	return fileReaderSummary{
		snapshots: leases.Active,
		direct:    direct,
		active:    leases.Active + direct,
		minimum:   minimum,
	}
}

// beginReaderFence diverts new epoch readers to the gated slow path. The
// caller must hold snapshotGate's write side, so diverted readers block on the
// gate instead of spinning, and must pair it with endReaderFence after its
// dependent publication (router update, visible state, cache unreachability)
// is complete.
func (c *Table) beginReaderFence() {
	c.readEpochs.BeginWriterFence()
	c.rcuEpochs.BeginWriterFence()
}

// endReaderFence releases the divert raised by beginReaderFence.
func (c *Table) endReaderFence() {
	c.rcuEpochs.EndWriterFence()
	c.readEpochs.EndWriterFence()
}

// Keep storeio imported for ReadEpochStats.
var _ storeio.ReadEpochStats
