package clusterbackup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmember"
)

type liveCollectExporter struct {
	payload []byte
	cut     GroupCut
	err     error
}

func (exporter liveCollectExporter) Export(_ context.Context, request LiveRequest, writer io.Writer) (GroupCut, error) {
	_, err := writer.Write(exporter.payload)
	if err != nil {
		return GroupCut{}, err
	}
	cut := exporter.cut
	cut.Group, cut.SourceMember = request.Group, request.SourceMember
	cut.ArtifactBytes = uint64(len(exporter.payload))
	cut.ArtifactHash = sha256.Sum256(exporter.payload)
	return cut, errors.Join(exporter.err)
}

func TestCollectLivePublishesCompleteVectorWithoutSecondDiskCopy(t *testing.T) {
	payloads := [][]byte{bytes.Repeat([]byte{1}, 8192), bytes.Repeat([]byte{2}, 12288)}
	groups := []raftmember.GroupKey{backupGroup(1), backupGroup(2)}
	authority := CatalogCut{Generation: 7, Digest: filled32(8), PolicyGeneration: 9, Groups: groups}
	sources := make([]LiveArtifactSource, len(groups))
	for index := range groups {
		sources[index] = LiveArtifactSource{Group: groups[index], SourceMember: uint64(index + 1),
			Exporter: liveCollectExporter{payload: payloads[index], cut: backupCut(byte(index + 1))}}
	}
	repository, err := OpenBackupRepository(t.TempDir(), repositoryLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer repository.Close()
	certificate, err := repository.CollectLive(t.Context(), filled32(10), authority, sources, acceptCuts)
	if err != nil || len(certificate.Groups) != 2 || repository.Stats().Artifacts != 2 {
		t.Fatalf("certificate=%+v stats=%+v err=%v", certificate, repository.Stats(), err)
	}
	for index, payload := range payloads {
		artifact, err := repository.OpenArtifact(certificate.Digest, index)
		if err != nil {
			t.Fatal(err)
		}
		got, readErr := io.ReadAll(artifact)
		if closeErr := artifact.Close(); readErr != nil || closeErr != nil || !bytes.Equal(got, payload) {
			t.Fatalf("artifact %d bytes=%d read=%v close=%v", index, len(got), readErr, closeErr)
		}
	}
}

func TestCollectLiveFailureAndCrashDraftRecoveryRemainUnpublished(t *testing.T) {
	root := t.TempDir()
	group := backupGroup(1)
	authority := CatalogCut{Generation: 7, Digest: filled32(8), PolicyGeneration: 9,
		Groups: []raftmember.GroupKey{group}}
	repository, err := OpenBackupRepository(root, repositoryLimits())
	if err != nil {
		t.Fatal(err)
	}
	source := LiveArtifactSource{Group: group, SourceMember: 1,
		Exporter: liveCollectExporter{payload: bytes.Repeat([]byte{1}, 8192), cut: backupCut(1), err: io.ErrUnexpectedEOF}}
	if _, err = repository.CollectLive(t.Context(), filled32(10), authority,
		[]LiveArtifactSource{source}, acceptCuts); !errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, ErrArtifactEvidence) ||
		strings.Contains(err.Error(), "\n") {
		t.Fatalf("partial export err=%q, want the source's own error alone", err)
	}
	if repository.Stats().Backups != 0 || repository.Stats().DiskBytes != 0 {
		t.Fatalf("partial stats=%+v", repository.Stats())
	}
	if err = repository.Close(); err != nil {
		t.Fatal(err)
	}
	// Simulate an external kill after a draft reached disk but before a
	// certificate existed. Recovery owns and durably removes it.
	if err = os.WriteFile(filepath.Join(root, liveDraftName(filled32(10), 0)), []byte("orphan"), 0o600); err != nil {
		t.Fatal(err)
	}
	repository, err = OpenBackupRepository(root, repositoryLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer repository.Close()
	if _, err = os.Stat(filepath.Join(root, liveDraftName(filled32(10), 0))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("orphan draft stat=%v", err)
	}
}

func TestCollectLiveExternalExitBeforeCertificateRecoversNoBackup(t *testing.T) {
	if os.Getenv("VIBEDB_LIVE_BACKUP_EXIT_HELPER") == "1" {
		root := os.Getenv("VIBEDB_LIVE_BACKUP_EXIT_ROOT")
		repository, err := openBackupRepository(root, repositoryLimits(), func(point repositoryFault) error {
			if point == faultAfterArtifactsSync {
				os.Exit(97)
			}
			return nil
		})
		if err != nil {
			os.Exit(96)
		}
		group := backupGroup(1)
		authority := CatalogCut{Generation: 7, Digest: filled32(8), PolicyGeneration: 9,
			Groups: []raftmember.GroupKey{group}}
		source := LiveArtifactSource{Group: group, SourceMember: 1,
			Exporter: liveCollectExporter{payload: bytes.Repeat([]byte{1}, 8192), cut: backupCut(1)}}
		_, _ = repository.CollectLive(context.Background(), filled32(10), authority,
			[]LiveArtifactSource{source}, acceptCuts)
		os.Exit(95)
	}
	root := t.TempDir()
	command := exec.Command(os.Args[0], "-test.run=^TestCollectLiveExternalExitBeforeCertificateRecoversNoBackup$")
	command.Env = append(os.Environ(), "VIBEDB_LIVE_BACKUP_EXIT_HELPER=1",
		"VIBEDB_LIVE_BACKUP_EXIT_ROOT="+root)
	err := command.Run()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 97 {
		t.Fatalf("helper err=%v", err)
	}
	repository, err := OpenBackupRepository(root, repositoryLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer repository.Close()
	if repository.Stats().Backups != 0 || repository.Stats().Artifacts != 0 || repository.Stats().DiskBytes != 0 {
		t.Fatalf("post-exit stats=%+v", repository.Stats())
	}
}

type funcLiveExporter struct {
	fn func(context.Context, LiveRequest, io.Writer) (GroupCut, error)
}

func (e funcLiveExporter) Export(ctx context.Context, req LiveRequest, w io.Writer) (GroupCut, error) {
	return e.fn(ctx, req, w)
}

func TestCollectLiveExportsShardsInParallelOffLockAndPreservesDeterministicOrder(t *testing.T) {
	const shardCount = 6
	dir := t.TempDir()
	limits := RepositoryLimits{MaxBackups: 4, MaxArtifacts: 32, MaxArtifactBytes: 1 << 20, MaxDiskBytes: 16 << 20}
	repo, err := OpenBackupRepository(dir, limits)
	if err != nil {
		t.Fatal(err)
	}
	defer repo.Close()

	// Publish one existing backup first so we can verify OpenBackupArtifact,
	// List, Stats, and Certificate remain completely unblocked while CollectLive
	// is actively streaming shards.
	existingPayload := bytes.Repeat([]byte("preexisting"), 512)
	existingCert := repositoryCertificate(t, existingPayload)
	if err := repo.Publish(existingCert, artifactInputs(existingPayload)...); err != nil {
		t.Fatal(err)
	}

	payloads := make([][]byte, shardCount)
	groups := make([]raftmember.GroupKey, shardCount)
	expectedCuts := make([]GroupCut, shardCount)
	for i := range shardCount {
		payloads[i] = bytes.Repeat([]byte{byte(i + 0x10)}, 4096+i*512)
		cut := backupCut(byte(i + 1))
		cut.SourceMember = uint64(i + 1)
		cut.ArtifactBytes = uint64(len(payloads[i]))
		cut.ArtifactHash = sha256.Sum256(payloads[i])
		groups[i] = cut.Group
		expectedCuts[i] = cut
	}
	op := filled32(0x51)
	authority := CatalogCut{Generation: 19, Digest: filled32(0x52), PolicyGeneration: 20, Groups: groups}
	wantCert, err := Certify(op, authority, expectedCuts)
	if err != nil {
		t.Fatal(err)
	}

	// Barrier proves at least 4 shards execute Export simultaneously (would
	// deadlock if CollectLive ran sequentially) and lets the test verify
	// concurrent repository reads succeed while exports are in flight.
	const minParallel = 4
	var active atomic.Int32
	var maxObserved atomic.Int32
	barrierReached := make(chan struct{})
	releaseExports := make(chan struct{})
	var barrierOnce sync.Once

	sources := make([]LiveArtifactSource, shardCount)
	for i := range shardCount {
		idx := i
		sources[i] = LiveArtifactSource{
			Group:        groups[i],
			SourceMember: uint64(i + 1),
			Exporter: funcLiveExporter{fn: func(ctx context.Context, req LiveRequest, w io.Writer) (GroupCut, error) {
				cur := active.Add(1)
				defer active.Add(-1)
				for {
					prev := maxObserved.Load()
					if cur <= prev || maxObserved.CompareAndSwap(prev, cur) {
						break
					}
				}
				if cur >= minParallel {
					barrierOnce.Do(func() { close(barrierReached) })
				}
				select {
				case <-releaseExports:
				case <-ctx.Done():
					return GroupCut{}, context.Cause(ctx)
				}
				// Stagger completion in reverse index order to stress deterministic ordering.
				time.Sleep(time.Duration(shardCount-idx) * time.Millisecond)
				if _, err := w.Write(payloads[idx]); err != nil {
					return GroupCut{}, err
				}
				return expectedCuts[idx], nil
			}},
		}
	}

	type collectRes struct {
		cert Certificate
		err  error
	}
	resCh := make(chan collectRes, 1)
	go func() {
		cert, collectErr := repo.CollectLive(t.Context(), op, authority, sources, acceptCuts)
		resCh <- collectRes{cert: cert, err: collectErr}
	}()

	select {
	case <-barrierReached:
	case <-time.After(5 * time.Second):
		close(releaseExports)
		t.Fatalf("CollectLive did not reach %d concurrent shard exports (maxObserved=%d)", minParallel, maxObserved.Load())
	}

	// While shards are mid-export, List, Stats, Certificate, and OpenBackupArtifact
	// must complete promptly without blocking on r.mu.Lock()!
	unblockedDone := make(chan error, 1)
	go func() {
		if summaries, lErr := repo.List(); lErr != nil || len(summaries) != 1 {
			unblockedDone <- errors.Join(errors.New("List failed"), lErr)
			return
		}
		if st := repo.Stats(); st.Backups != 1 {
			unblockedDone <- errors.New("Stats unexpected")
			return
		}
		if _, cErr := repo.Certificate(existingCert.Digest); cErr != nil {
			unblockedDone <- cErr
			return
		}
		art, oErr := repo.OpenBackupArtifact(t.Context(), existingCert.Operation, existingCert.Groups[0].Group)
		if oErr != nil {
			unblockedDone <- oErr
			return
		}
		got, rErr := io.ReadAll(art)
		closeErr := art.Close()
		if rErr != nil || closeErr != nil || !bytes.Equal(got, existingPayload) {
			unblockedDone <- errors.Join(errors.New("OpenBackupArtifact mismatch"), rErr, closeErr)
			return
		}
		unblockedDone <- nil
	}()

	select {
	case opErr := <-unblockedDone:
		if opErr != nil {
			close(releaseExports)
			t.Fatalf("concurrent repo ops during CollectLive failed: %v", opErr)
		}
	case <-time.After(2 * time.Second):
		close(releaseExports)
		t.Fatal("List/Stats/OpenBackupArtifact stalled behind CollectLive")
	}

	close(releaseExports)
	res := <-resCh
	if res.err != nil {
		t.Fatalf("CollectLive failed: %v", res.err)
	}
	if res.cert.Digest != wantCert.Digest || len(res.cert.Groups) != shardCount {
		t.Fatalf("non-deterministic cert digest=%x want=%x groups=%d", res.cert.Digest, wantCert.Digest, len(res.cert.Groups))
	}
	for i := range shardCount {
		if res.cert.Groups[i] != expectedCuts[i] {
			t.Fatalf("group[%d] order mismatch: got=%+v want=%+v", i, res.cert.Groups[i], expectedCuts[i])
		}
		art, err := repo.OpenArtifact(res.cert.Digest, i)
		if err != nil {
			t.Fatalf("OpenArtifact(%d): %v", i, err)
		}
		got, readErr := io.ReadAll(art)
		closeErr := art.Close()
		if readErr != nil || closeErr != nil || !bytes.Equal(got, payloads[i]) {
			t.Fatalf("artifact[%d] read=%v close=%v len=%d", i, readErr, closeErr, len(got))
		}
	}
	if maxObserved.Load() < minParallel {
		t.Fatalf("max concurrent exports=%d, want >=%d", maxObserved.Load(), minParallel)
	}
	t.Logf("CollectLive exported %d shards with peak concurrency=%d while List/Stats/OpenBackupArtifact remained unblocked",
		shardCount, maxObserved.Load())
}

func TestCollectLiveParallelFailureCancelsSiblingsCleansDraftsAndHandlesConcurrentRace(t *testing.T) {
	const shardCount = 4
	dir := t.TempDir()
	limits := RepositoryLimits{MaxBackups: 4, MaxArtifacts: 16, MaxArtifactBytes: 1 << 20, MaxDiskBytes: 8 << 20}
	repo, err := OpenBackupRepository(dir, limits)
	if err != nil {
		t.Fatal(err)
	}
	defer repo.Close()

	groups := make([]raftmember.GroupKey, shardCount)
	payloads := make([][]byte, shardCount)
	cuts := make([]GroupCut, shardCount)
	for i := range shardCount {
		groups[i] = backupGroup(byte(i + 1))
		payloads[i] = bytes.Repeat([]byte{byte(i + 1)}, 4096)
		cuts[i] = backupCut(byte(i + 1))
		cuts[i].SourceMember = uint64(i + 1)
		cuts[i].ArtifactBytes = uint64(len(payloads[i]))
		cuts[i].ArtifactHash = sha256.Sum256(payloads[i])
	}
	op := filled32(0x61)
	authority := CatalogCut{Generation: 21, Digest: filled32(0x62), PolicyGeneration: 22, Groups: groups}

	sentinelErr := errors.New("shard-2-boom")
	var siblingCanceled atomic.Int32
	failingSources := make([]LiveArtifactSource, shardCount)
	for i := range shardCount {
		idx := i
		failingSources[i] = LiveArtifactSource{
			Group:        groups[i],
			SourceMember: uint64(i + 1),
			Exporter: funcLiveExporter{fn: func(ctx context.Context, req LiveRequest, w io.Writer) (GroupCut, error) {
				if idx == 2 {
					_, _ = w.Write(payloads[idx][:128])
					return GroupCut{}, sentinelErr
				}
				_, _ = w.Write(payloads[idx][:512])
				select {
				case <-ctx.Done():
					siblingCanceled.Add(1)
					return GroupCut{}, ctx.Err()
				case <-time.After(5 * time.Second):
					return GroupCut{}, errors.New("sibling was not canceled")
				}
			}},
		}
	}
	if _, err := repo.CollectLive(t.Context(), op, authority, failingSources, acceptCuts); !errors.Is(err, sentinelErr) {
		t.Fatalf("parallel failure err=%v, want sentinelErr", err)
	}
	if siblingCanceled.Load() == 0 {
		t.Fatal("expected sibling shards to observe cancellation promptly")
	}
	if st := repo.Stats(); st.Backups != 0 || st.Artifacts != 0 || st.DiskBytes != 0 {
		t.Fatalf("stats after failed parallel collect=%+v", st)
	}
	repo.mu.RLock()
	leakedStaged := repo.stagedDiskBytes
	repo.mu.RUnlock()
	if leakedStaged != 0 {
		t.Fatalf("stagedDiskBytes leaked after failure: %d", leakedStaged)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), "lb-") || strings.HasPrefix(entry.Name(), "a-") || strings.HasPrefix(entry.Name(), "c-") {
			t.Fatalf("unexpected residue after parallel failure: %s", entry.Name())
		}
	}

	// Concurrent CollectLive calls for the SAME operation must both succeed
	// idempotently without colliding on draft files or deleting committed files.
	okSources := make([]LiveArtifactSource, shardCount)
	for i := range shardCount {
		idx := i
		okSources[i] = LiveArtifactSource{
			Group:        groups[i],
			SourceMember: uint64(i + 1),
			Exporter:     liveCollectExporter{payload: payloads[idx], cut: cuts[idx]},
		}
	}
	var wg sync.WaitGroup
	certs := make([]Certificate, 2)
	errs := make([]error, 2)
	for caller := range 2 {
		c := caller
		wg.Add(1)
		go func() {
			defer wg.Done()
			certs[c], errs[c] = repo.CollectLive(t.Context(), op, authority, okSources, acceptCuts)
		}()
	}
	wg.Wait()
	if errs[0] != nil || errs[1] != nil || certs[0].Digest != certs[1].Digest {
		t.Fatalf("concurrent same-op CollectLive errs=%v digests=%x/%x", errs, certs[0].Digest, certs[1].Digest)
	}
	if st := repo.Stats(); st.Backups != 1 || st.Artifacts != shardCount {
		t.Fatalf("stats after concurrent same-op=%+v", st)
	}
	for i := range shardCount {
		art, err := repo.OpenArtifact(certs[0].Digest, i)
		if err != nil {
			t.Fatalf("winner artifact[%d] broken after concurrent race: %v", i, err)
		}
		got, rErr := io.ReadAll(art)
		if cErr := art.Close(); rErr != nil || cErr != nil || !bytes.Equal(got, payloads[i]) {
			t.Fatalf("winner artifact[%d] read=%v close=%v", i, rErr, cErr)
		}
	}
}
