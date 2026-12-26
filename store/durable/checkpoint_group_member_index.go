package durable

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

// indexDDLOwner names who may run index DDL on a table. The zero value is a
// standalone table: a checkpoint-group member refuses, as before. A non-nil
// group is a WAL-backed group building on one of its own members; the build
// then takes the group mutex before the member writer at every step that can
// publish, which is the group's own lock order (g.mu -> member writer), so
// replicated apply and checkpoints interleave with the build between its
// bounded holds.
type indexDDLOwner struct {
	group *CheckpointGroup
}

func (o indexDDLOwner) lock(c *Table) {
	if o.group != nil {
		o.group.mu.Lock()
	}
	c.writer.Lock()
}

func (o indexDDLOwner) unlock(c *Table) {
	c.writer.Unlock()
	if o.group != nil {
		o.group.mu.Unlock()
	}
}

// admit reports whether this owner may change c's index catalog. A group
// owner is admitted only for its own member on the device-silent lane: the
// member's redo is the replicated log and its recovery root is the one named
// by checkpoint.roots, so a catalog generation is published in memory and
// made durable by the next group checkpoint.
func (o indexDDLOwner) admit(c *Table) error {
	if o.group == nil {
		return c.rejectCheckpointGroupOwner()
	}
	if c == nil || c.checkpointGroupRetired.Load() ||
		c.checkpointGroup.Load() != o.group || !o.group.walBacked ||
		!c.deviceSilentStructuralLane() {
		return ErrCheckpointGroupOwned
	}
	return nil
}

// admitLocked is admit plus the group's own usability, for callers that hold
// the group mutex.
func (o indexDDLOwner) admitLocked(c *Table) error {
	if err := o.admit(c); err != nil {
		return err
	}
	if o.group != nil {
		return o.group.checkUsableLocked()
	}
	return nil
}

// memberForIndexDDL resolves a WAL-backed group's member by name.
func (g *CheckpointGroup) memberForIndexDDL(member string) (*Table, error) {
	if g == nil {
		return nil, ErrCheckpointGroupOwned
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.checkUsableLocked(); err != nil {
		return nil, err
	}
	if !g.walBacked {
		return nil, fmt.Errorf(
			"%w: online index DDL requires a WAL-backed group",
			ErrCheckpointGroupOwned,
		)
	}
	c := g.memberByName(member)
	if c == nil {
		return nil, fmt.Errorf(
			"%w: member %q is outside the group", ErrCheckpointGroupOwned, member,
		)
	}
	return c, nil
}

// CreateMemberIndex builds and publishes a non-unique index on one member of
// a WAL-backed group while replicated apply continues. The scan and the
// resident preparation run between bounded holds; the closing catch-up and
// the catalog publication run under the group mutex and the member writer.
// The publication is device-silent: the next group checkpoint makes it
// durable. A crash before that reopens the member without the index, so the
// replicated DDL that issued this call runs it again. Replaying it against a
// member that already has an identical index succeeds; the same name with a
// different definition returns store.ErrIndexExists.
func (g *CheckpointGroup) CreateMemberIndex(
	ctx context.Context,
	member string,
	definition store.IndexDefinition,
) (store.IndexInfo, error) {
	if definition.Unique {
		// A unique local index would need replicated duplicate evidence
		// across the group's replicas; the manifest refuses it upstream.
		return store.IndexInfo{}, fmt.Errorf(
			"%w: unique member indexes are not built online",
			ErrPrimaryCutoverUnsupported,
		)
	}
	c, err := g.memberForIndexDDL(member)
	if err != nil {
		return store.IndexInfo{}, err
	}
	if info, present := c.declaredIndexInfo(definition); present {
		return info, nil
	}
	info, err := c.createIndexOwned(ctx, indexDDLOwner{group: g}, definition, false)
	if err == store.ErrIndexExists {
		// A concurrent replay may have published the same definition.
		if info, present := c.declaredIndexInfo(definition); present {
			return info, nil
		}
	}
	return info, err
}

// declaredIndexInfo reports whether c already declares exactly definition.
// A name declared with another definition is not present; the build then
// fails with store.ErrIndexExists.
func (c *Table) declaredIndexInfo(definition store.IndexDefinition) (store.IndexInfo, bool) {
	c.writer.Lock()
	defer c.writer.Unlock()
	if definition.Kind == store.IndexTin {
		for _, tin := range c.options.tinIndexes {
			if tin.Name == definition.Name {
				if slices.Equal(tin.Paths, definition.Paths) {
					return tinDeclaredIndexInfo(definition), true
				}
				return store.IndexInfo{}, false
			}
		}
		return store.IndexInfo{}, false
	}
	for _, index := range c.options.Indexes {
		if index.Name != definition.Name {
			continue
		}
		if index.Kind == definition.Kind && index.Unique == definition.Unique &&
			slices.Equal(index.Paths, definition.Paths) {
			return onlineIndexInfo(definition), true
		}
		return store.IndexInfo{}, false
	}
	return store.IndexInfo{}, false
}

// relieve answers a member's checkpoint pressure (the group fence, or a full
// fixed committer) during an owned build. A
// member whose fixed committer fills must flush, and on a group member only
// a group checkpoint may make a root durable. The caller holds the group
// mutex and the member writer; relieve runs the group checkpoint with the
// writer released (the checkpoint takes each member writer itself) and
// returns nil when the caller should retry the step that reported pressure.
// Any other error, or pressure on a standalone table, is returned unchanged.
func (o indexDDLOwner) relieve(c *Table, err error) error {
	if o.group == nil || !(errors.Is(err, ErrCheckpointGroupPressure) ||
		errors.Is(err, storeio.ErrCheckpointRequired)) {
		return err
	}
	c.writer.Unlock()
	checkpointErr := o.group.checkpointWALBackedLocked()
	c.writer.Lock()
	if checkpointErr != nil {
		return checkpointErr
	}
	if c.closed {
		return ErrClosed
	}
	return o.admitLocked(c)
}

// checkpointIfDue runs the group checkpoint ahead of a build step once the
// member has used half of a checkpoint window (committer queue, dirty cache,
// retired extents or the byte budget), the same rule group updates follow,
// so the build's structural cuts rarely meet a full window and force a
// checkpoint from inside a hold. The caller holds the group mutex and the
// member writer.
func (o indexDDLOwner) checkpointIfDue(c *Table) error {
	if o.group == nil || c.walBackedBudgetExceeded(o.group.opts.CheckpointBytes) == walBackedTriggerNone {
		return nil
	}
	return o.relieve(c, ErrCheckpointGroupPressure)
}

// flushPendingForStructural is c.flushPendingForStructural with group
// pressure relieved once.
func (o indexDDLOwner) flushPendingForStructural(c *Table) error {
	err := c.flushPendingForStructural()
	if err == nil {
		return nil
	}
	if err = o.relieve(c, err); err != nil {
		return err
	}
	return c.flushPendingForStructural()
}

// publish is publishOnlineIndexLocked with group pressure relieved once for a
// catalog-only publication. A publication carrying a prepared epoch is not
// retried: staging writes the aborted transaction's page refs into the
// epoch's leaves, so the build fails cleanly instead (the replicated DDL
// replays it). The leading flush, the one step that meets pressure in the
// ordinary case, is already relieved inside publishOnlineIndexLocked.
func (o indexDDLOwner) publish(
	c *Table,
	candidate normalizedFileStoreOptions,
	prepared *primaryExactPrepared,
	targetID uint32,
	drop *onlineIndexDrop,
	staging *onlineIndexStaging,
) error {
	err := c.publishOnlineIndexLocked(o, candidate, prepared, targetID, drop, staging)
	if err == nil || prepared != nil {
		return err
	}
	if err = o.relieve(c, err); err != nil {
		return err
	}
	return c.publishOnlineIndexLocked(o, candidate, prepared, targetID, drop, staging)
}
