package clusterbackup

import (
	"context"
	"crypto/sha256"
	"errors"
	"hash"
	"io"
	"sync"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

var ErrRestoreVerify = errors.New("clusterbackup: restore artifact verification failed")

const AbsoluteMaxRestoreArtifactBytes = uint64(1 << 40)

var verifySnapshotArtifact = replicatedstate.VerifySnapshotArtifact

// ArtifactSource opens the immutable artifact selected by operation and group.
// Implementations must not follow symlinks or substitute a newer artifact.
type ArtifactSource interface {
	OpenBackupArtifact(context.Context, [sha256.Size]byte, raftmember.GroupKey) (io.ReadCloser, error)
}

type RestoreVerifyOptions struct {
	Source           ArtifactSource
	MaxArtifactBytes uint64
	MaxTotalBytes    uint64
	PayloadBuffer    []byte
	// MaxConcurrency optionally bounds concurrent group verification workers.
	// Values <= 1 run sequentially using PayloadBuffer directly.
	MaxConcurrency int
	// BytesPerSecond and BurstBytes optionally throttle restore read I/O.
	BytesPerSecond int64
	BurstBytes     int64
	// Retry optionally retries transient artifact open/read I/O errors.
	Retry RetryPolicy
}

type countedHashReader struct {
	ctx     context.Context
	source  io.Reader
	limiter *RateLimiter
	hash    hash.Hash
	bytes   uint64
	maximum uint64
}

func (reader *countedHashReader) Read(dst []byte) (int, error) {
	if reader.ctx != nil {
		if cause := context.Cause(reader.ctx); cause != nil {
			return 0, cause
		}
	}
	if reader.bytes >= reader.maximum {
		var probe [1]byte
		count, err := reader.source.Read(probe[:])
		if count != 0 || err == nil {
			return 0, ErrRestoreVerify
		}
		return 0, err
	}
	if uint64(len(dst)) > reader.maximum-reader.bytes+1 {
		dst = dst[:reader.maximum-reader.bytes+1]
	}
	if reader.limiter != nil {
		burst := int(reader.limiter.Burst())
		if burst > 0 && len(dst) > burst {
			dst = dst[:burst]
		}
	}
	count, err := reader.source.Read(dst)
	if count > 0 {
		reader.bytes += uint64(count)
		if reader.hash != nil {
			_, _ = reader.hash.Write(dst[:count])
		}
		if reader.bytes > reader.maximum {
			return count, ErrRestoreVerify
		}
		if reader.limiter != nil {
			if waitErr := reader.limiter.WaitN(reader.ctx, count); waitErr != nil {
				return count, waitErr
			}
		}
	}
	return count, err
}

// VerifyRestoreArtifacts streams and verifies the complete certified vector,
// then returns only the non-serving staging permit. Memory is bounded by the
// caller-owned verifier buffer and one fixed evidence vector.
func VerifyRestoreArtifacts(ctx context.Context, certificate Certificate,
	restore [sha256.Size]byte, targetClusterID, targetClusterIncarnation [16]byte,
	options RestoreVerifyOptions,
) (RestoreStagingPermit, error) {
	if ctx == nil || options.Source == nil || options.MaxArtifactBytes == 0 ||
		options.MaxArtifactBytes > AbsoluteMaxRestoreArtifactBytes ||
		options.MaxTotalBytes < options.MaxArtifactBytes ||
		options.MaxTotalBytes > AbsoluteMaxRestoreArtifactBytes || len(certificate.Groups) == 0 {
		return RestoreStagingPermit{}, ErrRestoreVerify
	}
	// The build identity is compared before any artifact byte is read.
	if err := CheckBuildIdentity(certificate); err != nil {
		return RestoreStagingPermit{}, err
	}
	var total uint64
	for _, expected := range certificate.Groups {
		if expected.ArtifactBytes > options.MaxArtifactBytes || total > options.MaxTotalBytes-expected.ArtifactBytes {
			return RestoreStagingPermit{}, ErrRestoreVerify
		}
		total += expected.ArtifactBytes
	}

	limiter := NewRateLimiter(options.BytesPerSecond, options.BurstBytes)
	evidence := make([]ArtifactEvidence, len(certificate.Groups))

	verifyOne := func(vctx context.Context, index int, expected GroupCut, payloadBuf []byte, reusedHash hash.Hash) error {
		return Retry(vctx, options.Retry, func(_ int) error {
			if cause := context.Cause(vctx); cause != nil {
				return cause
			}
			artifact, err := options.Source.OpenBackupArtifact(vctx, certificate.Operation, expected.Group)
			if err != nil || artifact == nil {
				if err != nil && IsTransientError(err) {
					return err
				}
				return errors.Join(ErrRestoreVerify, err)
			}
			var (
				digest    hash.Hash
				published *PublishedArtifact
			)
			if pa, ok := artifact.(*PublishedArtifact); ok {
				published = pa
			} else {
				reusedHash.Reset()
				digest = reusedHash
			}
			reader := &countedHashReader{
				ctx:     vctx,
				source:  artifact,
				limiter: limiter,
				hash:    digest,
				maximum: options.MaxArtifactBytes,
			}
			manifest, verifyErr := verifySnapshotArtifact(reader,
				replicatedstate.SnapshotArtifactCallbacks{PayloadBuffer: payloadBuf})
			closeErr := artifact.Close()
			if verifyErr != nil {
				if cause := context.Cause(vctx); cause != nil {
					return cause
				}
				if IsTransientError(verifyErr) {
					return verifyErr
				}
				return errors.Join(ErrRestoreVerify, verifyErr, closeErr)
			}
			if closeErr != nil {
				if IsTransientError(closeErr) {
					return closeErr
				}
				return errors.Join(ErrRestoreVerify, closeErr)
			}
			if reader.bytes != expected.ArtifactBytes {
				return ErrRestoreVerify
			}
			var artifactHash [sha256.Size]byte
			if published != nil {
				verifiedHash, verifiedBytes, ok := published.verifiedDigest()
				if !ok || verifiedBytes != expected.ArtifactBytes {
					return ErrRestoreVerify
				}
				artifactHash = verifiedHash
			} else {
				digest.Sum(artifactHash[:0])
			}
			cut, err := GroupCutFromVerifiedArtifact(expected.SourceMember, manifest, artifactHash, reader.bytes)
			if err != nil || cut != expected {
				return errors.Join(ErrRestoreVerify, err)
			}
			evidence[index] = ArtifactEvidence{
				Group:                  cut.Group,
				SnapshotIndex:          cut.SnapshotIndex,
				SnapshotTerm:           cut.SnapshotTerm,
				Lineage:                cut.Lineage,
				RelationManifestDigest: cut.RelationManifestDigest,
				ArtifactHash:           cut.ArtifactHash,
				ArtifactBytes:          cut.ArtifactBytes,
				ArtifactManifestDigest: cut.ArtifactManifestDigest,
			}
			return nil
		})
	}

	concurrency := normalizeConcurrency(options.MaxConcurrency, len(certificate.Groups))
	if concurrency == 1 {
		workerHash := sha256.New()
		for index, expected := range certificate.Groups {
			if err := verifyOne(ctx, index, expected, options.PayloadBuffer, workerHash); err != nil {
				if cause := context.Cause(ctx); cause != nil {
					return RestoreStagingPermit{}, cause
				}
				if errors.Is(err, ErrRestoreVerify) {
					return RestoreStagingPermit{}, err
				}
				return RestoreStagingPermit{}, errors.Join(ErrRestoreVerify, err)
			}
		}
	} else {
		workerCtx, cancel := context.WithCancelCause(ctx)
		defer cancel(nil)
		jobs := make(chan int, len(certificate.Groups))
		for i := range certificate.Groups {
			jobs <- i
		}
		close(jobs)
		var errMu sync.Mutex
		var firstErr error
		var wg sync.WaitGroup
		wg.Add(concurrency)
		bufLen := len(options.PayloadBuffer)
		for range concurrency {
			go func() {
				defer wg.Done()
				var localBuf []byte
				if bufLen > 0 {
					localBuf = make([]byte, bufLen)
				}
				workerHash := sha256.New()
				for index := range jobs {
					if err := verifyOne(workerCtx, index, certificate.Groups[index], localBuf, workerHash); err != nil {
						errMu.Lock()
						if firstErr == nil {
							firstErr = err
							cancel(err)
						}
						errMu.Unlock()
						return
					}
				}
			}()
		}
		wg.Wait()
		if firstErr != nil {
			if cause := context.Cause(ctx); cause != nil {
				return RestoreStagingPermit{}, cause
			}
			if errors.Is(firstErr, ErrRestoreVerify) {
				return RestoreStagingPermit{}, firstErr
			}
			return RestoreStagingPermit{}, errors.Join(ErrRestoreVerify, firstErr)
		}
	}

	permit, err := AdmitRestore(certificate, evidence, restore, targetClusterID, targetClusterIncarnation)
	if err != nil {
		return RestoreStagingPermit{}, errors.Join(ErrRestoreVerify, err)
	}
	return permit, nil
}
