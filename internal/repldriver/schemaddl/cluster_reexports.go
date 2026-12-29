package schemaddl

import (
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/schemachange"
)

// Domain-owned re-exports allowing sql/driver (!norepl) to depend exclusively
// on internal/repldriver/schemaddl rather than importing cluster packages directly.
const (
	CurrentTupleVersion      = distribution.CurrentTupleVersion
	DefaultVirtualBucketBits = distribution.DefaultVirtualBucketBits
	NativeMapperVersion      = distribution.NativeMapperVersion
	MaxRelationsPerBundle    = replication.MaxRelationsPerBundle
	NotAborted               = schemachange.NotAborted
)

type (
	DataReadCut               = replicatedstate.DataReadCut
	SchemaImageAudit          = replicatedstate.SchemaImageAudit
	SchemaSourceRecoveryProof = replicatedstate.SchemaSourceRecoveryProof
	SnapshotFence             = replicatedstate.SnapshotFence
	TransitionCapture         = replicatedstate.TransitionCapture
	TransitionCaptureTarget   = replicatedstate.TransitionCaptureTarget
	RelationID                = replication.RelationID
	CaptureConfig             = schemachange.CaptureConfig
	CaptureDescriptor         = schemachange.CaptureDescriptor
	CaptureWorkspace          = schemachange.CaptureWorkspace
	Cursor                    = schemachange.Cursor
	Entry                     = schemachange.Entry
	SourceCapture             = schemachange.SourceCapture
)
