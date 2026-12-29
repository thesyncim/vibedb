package splitcontroller

import (
	"bytes"
	"errors"

	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/store/durable"
)

func (s *DurableRuntimeStore) persistTypedState(
	kind RuntimeStateKind, child uint8, revision uint64, maxBytes int,
	raw []byte, err error,
) error {
	if err != nil || len(raw) > maxBytes {
		return errors.Join(ErrRuntimeStore, err)
	}
	return s.Persist(kind, child, revision, raw)
}

func loadTypedState[T any](
	s *DurableRuntimeStore,
	kind RuntimeStateKind, child uint8,
	unwrap func([]byte) ([]byte, error),
	open func([]byte) (T, error),
	validate func(T) error,
	encode func(T) ([]byte, error),
) (T, uint64, bool, error) {
	var zero T
	state, ok, err := s.Load(kind, child)
	if err != nil || !ok {
		return zero, 0, ok, err
	}
	payload := state.Payload
	if unwrap != nil {
		payload, err = unwrap(payload)
		if err != nil {
			return zero, 0, false, err
		}
	}
	value, err := open(payload)
	if err != nil {
		return zero, 0, false, errors.Join(ErrRuntimeStore, err)
	}
	if err = validate(value); err != nil {
		return zero, 0, false, errors.Join(ErrRuntimeStore, err)
	}
	canonical, err := encode(value)
	if err != nil || !bytes.Equal(canonical, payload) {
		return zero, 0, false, errors.Join(ErrRuntimeStore, err)
	}
	return value, state.Revision, true, nil
}

// PersistSourceCapture records only the bounded identity and published head of
// a source capture. Transition payloads remain in the opaque table that
// replicated apply updates atomically with source publication.
func (s *DurableRuntimeStore) PersistSourceCapture(
	revision uint64,
	capture *rangesplit.SourceCapture,
) error {
	descriptor, err := capture.Descriptor()
	if err != nil {
		return errors.Join(ErrRuntimeStore, err)
	}
	raw, err := rangesplit.AppendSourceCaptureDescriptor(nil, descriptor)
	return s.persistTypedState(RuntimeStateCapture, 0, revision, MaxCaptureControlBytes, raw, err)
}

// LoadSourceCaptureDescriptor decodes and binds a recovered capture record to
// the exact immutable partition plan. It does not grant transition authority;
// RecoverSourceCapture performs the table and replicated-state proof.
func (s *DurableRuntimeStore) LoadSourceCaptureDescriptor(
	partitioner *rangesplit.Partitioner,
) (rangesplit.SourceCaptureDescriptor, uint64, bool, error) {
	return loadTypedState(s, RuntimeStateCapture, 0, nil,
		rangesplit.OpenSourceCaptureDescriptor,
		func(d rangesplit.SourceCaptureDescriptor) error {
			if partitioner == nil {
				return ErrRuntimeStore
			}
			return partitioner.ValidateSourceCaptureDescriptor(d)
		},
		func(d rangesplit.SourceCaptureDescriptor) ([]byte, error) {
			return rangesplit.AppendSourceCaptureDescriptor(nil, d)
		},
	)
}

// RecoverSourceCapture reconstructs the live transition authority after a
// restart. Begin scans the opaque capture table with bounded workspace
// and proves every retained entry against sourceState. The final canonical
// descriptor comparison prevents a newer, older, or copied table from
// being accepted under this operation's manifest-bound control record.
func (s *DurableRuntimeStore) RecoverSourceCapture(
	partitioner *rangesplit.Partitioner,
	targetName string,
	collection *durable.Table,
	sourceState replicatedstate.State,
) (*rangesplit.SourceCapture, uint64, bool, error) {
	descriptor, revision, ok, err := s.LoadSourceCaptureDescriptor(partitioner)
	if err != nil || !ok {
		return nil, revision, ok, err
	}
	capture, err := rangesplit.NewSourceCapture(partitioner, targetName, collection)
	if err != nil {
		return nil, 0, false, errors.Join(ErrRuntimeStore, err)
	}
	// A recovered table must already contain its header. A nil publisher
	// deliberately prevents this path from manufacturing fresh authority.
	if err = capture.Begin(sourceState, nil); err != nil {
		return nil, 0, false, errors.Join(ErrRuntimeStore, err)
	}
	recovered, err := capture.Descriptor()
	if err != nil || recovered != descriptor {
		return nil, 0, false, errors.Join(ErrRuntimeStore, err)
	}
	return capture, revision, true, nil
}

// PersistChildArtifacts stores the complete bounded manifest set, not the
// artifact payloads themselves.
func (s *DurableRuntimeStore) PersistChildArtifacts(
	revision uint64,
	set rangesplit.ChildArtifactSet,
) error {
	raw, err := rangesplit.AppendChildArtifactSet(nil, set)
	return s.persistTypedState(RuntimeStateArtifacts, 0, revision, MaxArtifactControlBytes, raw, err)
}

// LoadChildArtifacts reconstructs the manifest authority and binds it to the
// exact partition plan. Artifact bytes remain independently authenticated by
// the descriptors when their repositories are opened.
func (s *DurableRuntimeStore) LoadChildArtifacts(
	partitioner *rangesplit.Partitioner,
) (rangesplit.ChildArtifactSet, uint64, bool, error) {
	return loadTypedState(s, RuntimeStateArtifacts, 0, nil,
		rangesplit.OpenChildArtifactSet,
		func(set rangesplit.ChildArtifactSet) error {
			if partitioner == nil {
				return ErrRuntimeStore
			}
			return partitioner.ValidateChildArtifactSet(set)
		},
		func(set rangesplit.ChildArtifactSet) ([]byte, error) {
			return rangesplit.AppendChildArtifactSet(nil, set)
		},
	)
}

func (s *DurableRuntimeStore) PersistTailCursor(
	revision uint64,
	cursor rangesplit.TailCursor,
) error {
	raw, err := rangesplit.AppendTailCursor(nil, cursor)
	return s.persistTypedState(RuntimeStateTail, 0, revision, MaxTailControlBytes, raw, err)
}

func (s *DurableRuntimeStore) LoadTailCursor(
	partitioner *rangesplit.Partitioner,
) (rangesplit.TailCursor, uint64, bool, error) {
	return loadTypedState(s, RuntimeStateTail, 0, nil,
		rangesplit.OpenTailCursor,
		func(c rangesplit.TailCursor) error {
			if partitioner == nil {
				return ErrRuntimeStore
			}
			return partitioner.ValidateTailCursor(c)
		},
		func(c rangesplit.TailCursor) ([]byte, error) {
			return rangesplit.AppendTailCursor(nil, c)
		},
	)
}

// PersistChildStage stores only the constant-size authenticated destination
// cursor. Child rows remain in their independently durable table.
func (s *DurableRuntimeStore) PersistChildStage(
	child uint8,
	revision uint64,
	cursor rangesplit.ChildStageCursor,
) error {
	if cursor.Child() != child {
		return ErrRuntimeStore
	}
	raw, err := rangesplit.AppendChildStageCursor(nil, &cursor)
	return s.persistTypedState(RuntimeStateStage, child, revision, MaxTailControlBytes, raw, err)
}

// LoadChildStage reconstructs one canonical destination cursor and binds it
// to the exact child manifest and partition plan.
func (s *DurableRuntimeStore) LoadChildStage(
	partitioner *rangesplit.Partitioner,
	expected rangesplit.ChildArtifactManifest,
	child uint8,
) (rangesplit.ChildStageCursor, uint64, bool, error) {
	return loadTypedState(s, RuntimeStateStage, child, nil,
		func(raw []byte) (rangesplit.ChildStageCursor, error) {
			cursor, err := rangesplit.OpenChildStageCursor(raw)
			if err != nil || cursor == nil || cursor.Child() != child {
				return rangesplit.ChildStageCursor{}, errors.Join(ErrRuntimeStore, err)
			}
			return *cursor, nil
		},
		func(c rangesplit.ChildStageCursor) error {
			if partitioner == nil {
				return ErrRuntimeStore
			}
			return partitioner.ValidateChildStageCursor(expected, c)
		},
		func(c rangesplit.ChildStageCursor) ([]byte, error) {
			return rangesplit.AppendChildStageCursor(nil, &c)
		},
	)
}

// PersistCutoverCertificate publishes the bounded immutable proof only after
// the source fence and every non-retained child seal have settled durably.
// The certificate is topology evidence, never catalog publication authority.
func (s *DurableRuntimeStore) PersistCutoverCertificate(
	revision uint64,
	certificate rangesplit.CutoverCertificate,
) error {
	raw, err := rangesplit.AppendCutoverCertificate(nil, &certificate)
	return s.persistTypedState(RuntimeStateCertificate, 0, revision, MaxCertificateBytes, raw, err)
}

// LoadCutoverCertificate returns an exact canonical certificate bound to the
// supplied immutable split plan. It performs no source or child data scan.
func (s *DurableRuntimeStore) LoadCutoverCertificate(
	partitioner *rangesplit.Partitioner,
) (rangesplit.CutoverCertificate, uint64, bool, error) {
	return loadTypedState(s, RuntimeStateCertificate, 0, nil,
		func(raw []byte) (rangesplit.CutoverCertificate, error) {
			cert, err := rangesplit.OpenCutoverCertificate(raw)
			if err != nil || cert == nil {
				return rangesplit.CutoverCertificate{}, errors.Join(ErrRuntimeStore, err)
			}
			return *cert, nil
		},
		func(cert rangesplit.CutoverCertificate) error {
			if partitioner == nil {
				return ErrRuntimeStore
			}
			return partitioner.VerifyCutoverCertificate(cert)
		},
		func(cert rangesplit.CutoverCertificate) ([]byte, error) {
			return rangesplit.AppendCutoverCertificate(nil, &cert)
		},
	)
}

// PersistRetainedPrune stores the bounded post-publication cleanup cursor.
// Pending delete keys are part of the authenticated cursor so an admitted but
// unobserved batch is reconstructed byte-identically after restart.
func (s *DurableRuntimeStore) PersistRetainedPrune(
	revision uint64,
	cursor rangesplit.RetainedPruneCursor,
) error {
	raw, err := rangesplit.AppendRetainedPruneCursor(nil, &cursor)
	return s.persistTypedState(RuntimeStatePrune, 0, revision, MaxPruneControlBytes, raw, err)
}

func (s *DurableRuntimeStore) LoadRetainedPrune(
	partitioner *rangesplit.Partitioner,
	certificate rangesplit.CutoverCertificate,
) (rangesplit.RetainedPruneCursor, uint64, bool, error) {
	return loadTypedState(s, RuntimeStatePrune, 0,
		func(raw []byte) ([]byte, error) {
			unwrapped, _, err := openRetainedPruneRecord(raw)
			return unwrapped, err
		},
		func(raw []byte) (rangesplit.RetainedPruneCursor, error) {
			cursor, err := rangesplit.OpenRetainedPruneCursor(raw)
			if err != nil || cursor == nil {
				return rangesplit.RetainedPruneCursor{}, errors.Join(ErrRuntimeStore, err)
			}
			return *cursor, nil
		},
		func(cursor rangesplit.RetainedPruneCursor) error {
			if partitioner == nil || cursor.OperationID() != [32]byte(s.operation) ||
				(cursor.Phase() == rangesplit.RetainedPruneComplete &&
					partitioner.VerifyRetainedPruneCompletion(certificate, cursor.OperationID(), cursor) != nil) {
				return ErrRuntimeStore
			}
			return nil
		},
		func(cursor rangesplit.RetainedPruneCursor) ([]byte, error) {
			return rangesplit.AppendRetainedPruneCursor(nil, &cursor)
		},
	)
}
