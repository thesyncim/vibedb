package clusterdriver

const (
	// SystemTableName is the internal table carrying replicated apply state.
	SystemTableName = "__vibedb_replicated_state"
	// TransitionCaptureTableName is the internal table carrying split capture state.
	TransitionCaptureTableName = "__vibedb_split_capture"
)

// ReadCut reports which keys of each relation a shard read cut owns.
type ReadCut interface {
	FullOwnership() bool
	OwnsKey(relation RelationID, key []byte) bool
}

// RelationID identifies a replicated relation inside a read cut.
type RelationID = uint16
