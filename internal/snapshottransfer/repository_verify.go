package snapshottransfer

import (
	"bufio"
	"context"
	"crypto/sha256"
	"errors"
	"hash"
	"io"
	"os"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/migrationbudget"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

type verifierScratch struct {
	reader  *bufio.Reader
	payload []byte
	hash    hash.Hash
	sum     [sha256.Size]byte
	limited io.LimitedReader
}

// Read hashes each byte as it enters the buffered verifier, including bytes
// read ahead of a malformed header.
func (s *verifierScratch) Read(p []byte) (int, error) {
	n, err := s.limited.Read(p)
	if n > 0 {
		if written, writeErr := s.hash.Write(p[:n]); writeErr != nil {
			return written, writeErr
		}
	}
	return n, err
}

const maxPooledVerifierPayloadBytes = 256 << 10

func (s *verifierScratch) release() {
	verifierScratchPool.Put(s)
}

func (s *verifierScratch) resetForPool() bool {
	s.reader.Reset(nil)
	s.limited.R = nil
	s.hash.Reset()
	s.payload = memlife.ReuseBytes(s.payload, maxPooledVerifierPayloadBytes)
	return true
}

var verifierScratchPool = memlife.NewPool(func() *verifierScratch {
	return &verifierScratch{
		reader:  bufio.NewReaderSize(nil, 64<<10),
		payload: make([]byte, 0, 64<<10),
		hash:    sha256.New(),
	}
}, (*verifierScratch).resetForPool)

func verifyArtifactFile(
	ctx context.Context, budget *migrationbudget.Budget, lease *migrationbudget.Lease,
	budgeted bool, verify func(*os.File, Descriptor) error, f *os.File, d Descriptor,
) error {
	if budgeted {
		return verifyReplicatedArtifactWithHashBudgeted(ctx, budget, lease, f, d)
	}
	if err := verifyFileHashBudgeted(ctx, budget, lease, f, d); err != nil {
		return err
	}
	return verify(f, d)
}

// verifyReplicatedArtifactWithHashBudgeted fuses full-artifact SHA-256
// authentication and replicated-state manifest/row verification into a single
// buffered streaming read pass, enforcing exact file size and EOF fail-closed.
func verifyReplicatedArtifactWithHashBudgeted(
	ctx context.Context, budget *migrationbudget.Budget, lease *migrationbudget.Lease,
	f *os.File, d Descriptor,
) error {
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if info.Size() != int64(DescriptorBytes)+int64(d.ArtifactBytes) {
		return ErrChunk
	}
	if _, err := f.Seek(DescriptorBytes, io.SeekStart); err != nil {
		return err
	}
	var src io.Reader = f
	if budget != nil {
		src = budgetedReader{ctx: ctx, budget: budget, lease: lease, reader: f, cost: verifyReadCost}
	}
	scratch := verifierScratchPool.Get()
	defer scratch.release()
	scratch.hash.Reset()
	scratch.limited.R = src
	scratch.limited.N = int64(d.ArtifactBytes)
	scratch.reader.Reset(scratch)
	manifest, verifyErr := replicatedstate.VerifySnapshotArtifact(
		scratch.reader, replicatedstate.SnapshotArtifactCallbacks{
			PayloadBuffer: scratch.payload[:0],
		},
	)
	if verifyErr != nil {
		if errors.Is(verifyErr, context.Canceled) || errors.Is(verifyErr, context.DeadlineExceeded) ||
			errors.Is(verifyErr, migrationbudget.ErrInvalidConfig) {
			return verifyErr
		}
		if ctxErr := ctx.Err(); ctxErr != nil && errors.Is(verifyErr, ctxErr) {
			return verifyErr
		}
		// Finish the hash through the same bounded, paced reader before
		// releasing it. A hash mismatch takes precedence over a format error.
		_, drainErr := io.Copy(io.Discard, scratch)
		if drainErr != nil && (errors.Is(drainErr, context.Canceled) || errors.Is(drainErr, context.DeadlineExceeded)) {
			return drainErr
		}
		scratch.hash.Sum(scratch.sum[:0])
		if drainErr == nil && scratch.limited.N == 0 && scratch.sum != d.ArtifactHash {
			return errors.Join(ErrChunk, verifyErr)
		}
		return errors.Join(ErrDescriptor, verifyErr)
	}
	scratch.hash.Sum(scratch.sum[:0])
	if scratch.limited.N != 0 {
		return ErrChunk
	}
	var extra [1]byte
	if n, eofErr := f.Read(extra[:]); n != 0 || !errors.Is(eofErr, io.EOF) {
		return ErrChunk
	}
	if scratch.sum != d.ArtifactHash {
		return ErrChunk
	}
	if !manifestMatchesDescriptor(manifest, d) {
		return ErrDescriptor
	}
	return nil
}

func manifestMatchesDescriptor(manifest replicatedstate.SnapshotArtifactManifest, d Descriptor) bool {
	return manifest.EncodedBytes == d.ArtifactBytes &&
		manifest.State.Applied == d.SnapshotIndex && manifest.State.LastTerm == d.SnapshotTerm &&
		manifest.State.ReplicaSetVersion == d.ReplicaSetVersion &&
		manifest.State.Binding.SchemaGeneration == d.SchemaGeneration &&
		manifest.State.LastEntryDigest == d.Lineage &&
		manifest.State.Binding.ClusterID == d.Group.ClusterID &&
		manifest.State.Binding.ClusterIncarnation == d.Group.ClusterIncarnation &&
		manifest.State.Binding.TopologyRecoveryEpoch == d.Group.TopologyRecoveryEpoch &&
		manifest.State.Binding.ShardIncarnation == d.Group.ShardIncarnation &&
		manifest.State.Binding.GroupID == d.Group.GroupID
}

func verifyFileHashBudgeted(
	ctx context.Context, budget *migrationbudget.Budget, lease *migrationbudget.Lease,
	f *os.File, d Descriptor,
) error {
	if _, err := f.Seek(DescriptorBytes, io.SeekStart); err != nil {
		return err
	}
	s := sha256Pool.Get()
	s.h.Reset()
	defer sha256Pool.Put(s)
	var reader io.Reader = f
	if budget != nil {
		reader = budgetedReader{ctx: ctx, budget: budget, lease: lease, reader: f, cost: verifyReadCost}
	}
	if _, err := io.CopyN(s.h, reader, int64(d.ArtifactBytes)); err != nil {
		return err
	}
	s.h.Sum(s.sum[:0])
	if s.sum != d.ArtifactHash {
		return ErrChunk
	}
	return nil
}

func verifyReplicatedArtifact(f *os.File, d Descriptor) error {
	return verifyReplicatedArtifactWithHashBudgeted(context.Background(), nil, nil, f, d)
}
