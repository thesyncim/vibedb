package query

import "github.com/thesyncim/vibedb/internal/scratchlease"

// Separate the key pass, ordinal pass and additional merge levels.
// Each reader can hold both passes at once. Allocate on demand, with
// no waiting for other queries and no per-connection reservation.
var groupBatches [3]scratchlease.Pool[groupBatch]
var groupWorkspaces scratchlease.Pool[pageGroups]

func takeGroupBatch(phase int) *groupBatch   { return groupBatches[phase].Get() }
func putGroupBatch(phase int, b *groupBatch) { groupBatches[phase].Put(b) }
func takePageGroups() *pageGroups            { return groupWorkspaces.Get() }
func putPageGroups(g *pageGroups)            { groupWorkspaces.Put(g) }
