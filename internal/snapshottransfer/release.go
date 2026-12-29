package snapshottransfer

import (
	"context"
	"crypto/sha256"
	"errors"
	"os"

	"github.com/thesyncim/vibedb/internal/raftmember"
)

func (r *Repository) ReleaseInstalledArtifact(
	ctx context.Context,
	request BootstrapRequest,
	identity raftmember.RuntimeIdentity,
) error {
	if ctx == nil || context.Cause(ctx) != nil || !validBootstrapRequest(request) ||
		!runtimeMatchesDescriptor(identity, request.Descriptor) {
		return ErrBootstrapConflict
	}
	return r.ReleasePublished(ArtifactReleaseRequest(request))
}

// ArtifactReleaseRequest binds reclamation to the exact orchestrated replica
// operation and step which certified installation. Authentication and
// authorization remain the control plane's responsibility; the repository
// rejects anonymous or descriptor-ambiguous release requests.
type ArtifactReleaseRequest struct {
	Operation  [sha256.Size]byte
	Step       [sha256.Size]byte
	Descriptor Descriptor
}

func (q ArtifactReleaseRequest) Valid() bool {
	return q.Operation != ([sha256.Size]byte{}) && q.Step != ([sha256.Size]byte{}) && q.Descriptor.Valid()
}

type retireSpec struct {
	target       string
	requireFull  bool
	removeCursor bool
	validate     bool
	renameFault  repositoryFault
	unlinkFault  repositoryFault
	syncFault    repositoryFault
}

// ReleasePublished durably retires one immutable published artifact. Rename
// to the deleting namespace is the commit point. A crash after that point is
// completed during repository recovery; retries before or after recovery are
// idempotent. Staged artifacts are never released by this API.
func (r *Repository) ReleasePublished(q ArtifactReleaseRequest) error {
	if r == nil || !q.Valid() {
		return ErrDescriptor
	}
	_, err := r.retireArtifact(q.Descriptor, retireSpec{
		target:      deletingArtifactName(q.Descriptor.ArtifactHash),
		requireFull: true,
		renameFault: faultAfterReleaseRename,
		unlinkFault: faultAfterReleaseUnlink,
		syncFault:   faultAfterReleaseSync,
	})
	return err
}

// AbandonArtifact durably retires either a staged or published artifact after
// the caller has obtained an exact replicated abandonment witness. Rename to
// the abandoning namespace is the commit point. Recovery completes partial
// deletion without treating an incomplete stage as a valid publication.
func (r *Repository) AbandonArtifact(w ArtifactAbandonmentWitness) (uint64, error) {
	if r == nil || !w.Valid() {
		return 0, ErrAbandonment
	}
	return r.retireArtifact(w.Descriptor, retireSpec{
		target:       abandoningArtifactName(w.Artifact),
		removeCursor: true,
		validate:     true,
		renameFault:  faultAfterAbandonRename,
		unlinkFault:  faultAfterAbandonUnlink,
		syncFault:    faultAfterAbandonSync,
	})
}

func (r *Repository) retireArtifact(d Descriptor, spec retireSpec) (uint64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return 0, ErrRepository
	}
	rec := r.recordGetLocked(d.ArtifactHash)
	if rec == nil {
		// An exact retry after recovery observes no live namespace.
		if _, err := r.root.Lstat(spec.target); err == nil {
			if spec.validate {
				if err = r.validateAbandoning(spec.target, d); err != nil {
					return 0, err
				}
			}
			return 0, r.finishRetire(nil, d, spec, 0)
		} else if !errors.Is(err, os.ErrNotExist) {
			return 0, err
		}
		return 0, nil
	}
	if rec.descriptor != d {
		return 0, ErrStaleFence
	}
	if rec.finishing || rec.appending {
		return 0, ErrArtifactBusy
	}
	if spec.requireFull && !rec.complete {
		return 0, ErrStaleFence
	}
	if rec.readers.Load() != 0 {
		return 0, ErrArtifactBusy
	}
	if err := closeField(&rec.stageFile, (*os.File).Close); err != nil {
		return 0, err
	}
	if err := closeField(&rec.file, (*os.File).Close); err != nil {
		return 0, err
	}
	owned := rec.ownedBytes(spec.removeCursor)
	live := rec.stage
	if rec.complete {
		live = rec.published
	}
	if _, err := r.root.Lstat(spec.target); errors.Is(err, os.ErrNotExist) {
		if err = r.root.Rename(live, spec.target); errors.Is(err, os.ErrNotExist) {
			// The unlink may have completed while its result was unknown. The
			// following directory sync makes that absence authoritative.
			return 0, r.finishRetire(rec, d, spec, owned)
		} else if err != nil {
			return 0, err
		}
		if err = r.inject(spec.renameFault); err != nil {
			return 0, errors.Join(ErrOutcomeUnknown, err)
		}
	} else if err != nil {
		return 0, err
	} else if spec.validate {
		if err = r.validateAbandoning(spec.target, d); err != nil {
			return 0, err
		}
	}
	if err := r.finishRetire(rec, d, spec, owned); err != nil {
		return 0, err
	}
	return owned, nil
}

func (r *Repository) validateAbandoning(name string, expected Descriptor) error {
	file, actual, _, err := openAndValidateArtifact(r.root, name, r.limits.MaxArtifactBytes, expected.ArtifactHash, false)
	if err != nil {
		return err
	}
	closeErr := file.Close()
	if closeErr != nil || actual != expected {
		return errors.Join(ErrRepository, closeErr)
	}
	return nil
}

func (r *Repository) finishRetire(rec *record, d Descriptor, spec retireSpec, owned uint64) error {
	if err := syncRoot(r.root); err != nil {
		return errors.Join(ErrOutcomeUnknown, err)
	}
	if spec.removeCursor {
		_, cursor, _, _ := artifactNames(d.ArtifactHash)
		if err := r.root.Remove(cursor); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	if err := r.root.Remove(spec.target); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := r.inject(spec.unlinkFault); err != nil {
		return errors.Join(ErrOutcomeUnknown, err)
	}
	if err := syncRoot(r.root); err != nil {
		return errors.Join(ErrOutcomeUnknown, err)
	}
	if err := r.inject(spec.syncFault); err != nil {
		return errors.Join(ErrOutcomeUnknown, err)
	}
	if rec != nil {
		r.subtractDisk(owned)
		r.recordDeleteLocked(d.ArtifactHash)
	}
	return nil
}
