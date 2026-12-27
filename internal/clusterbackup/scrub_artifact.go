package clusterbackup

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// One sequential scrub owns these buffers for the entire repository walk.
// The flat buffer is borrowed. The chunk and snapshot buffers grow on demand.
type artifactScrubber struct {
	root       *os.Root
	limiter    *RateLimiter
	report     *ScrubReport
	certs      map[[sha256.Size]byte]Certificate
	flatFiles  map[[sha256.Size]byte]map[int]string
	chunkFiles map[[sha256.Size]byte]string
	// Presence records a reference, even to a corrupt chunk. The value
	// records whether it has already contributed to the verified counts.
	chunks                          map[[sha256.Size]byte]bool
	flat, encoded, decoded, payload []byte
}

func (s *artifactScrubber) flatArtifact(
	ctx context.Context, backupHex string, groupIndex int, fileName string, cut GroupCut,
) (bool, error) {
	report := s.report
	readBuf := s.flat
	file, err := openBackupRegular(s.root, fileName, os.O_RDONLY, 0)
	if err != nil {
		report.Findings = append(report.Findings, ScrubFinding{
			Kind:       "artifact_unreadable",
			Backup:     backupHex,
			File:       fileName,
			GroupIndex: groupIndex,
			Detail:     err.Error(),
		})
		return false, nil
	}
	defer file.Close()

	info, statErr := file.Stat()
	if statErr != nil || info.Size() < 0 {
		report.Findings = append(report.Findings, ScrubFinding{
			Kind:       "artifact_unreadable",
			Backup:     backupHex,
			File:       fileName,
			GroupIndex: groupIndex,
			Detail:     fmt.Sprintf("stat artifact: %v", statErr),
		})
		return false, nil
	}
	ok := true
	if uint64(info.Size()) != cut.ArtifactBytes {
		ok = false
		kind := "artifact_size_mismatch"
		if uint64(info.Size()) < cut.ArtifactBytes {
			kind = "artifact_truncated"
		}
		report.Findings = append(report.Findings, ScrubFinding{
			Kind:       kind,
			Backup:     backupHex,
			File:       fileName,
			GroupIndex: groupIndex,
			Detail:     fmt.Sprintf("artifact size=%d expected=%d", info.Size(), cut.ArtifactBytes),
		})
	}

	h := sha256.New()
	var (
		total    uint64
		magic    [8]byte
		magicLen int
	)
	for {
		if cause := context.Cause(ctx); cause != nil {
			return false, cause
		}
		n, readErr := file.Read(readBuf)
		if n > 0 {
			if err := s.limiter.WaitN(ctx, n); err != nil {
				return false, err
			}
			if magicLen < len(magic) {
				magicLen += copy(magic[magicLen:], readBuf[:n])
			}
			_, _ = h.Write(readBuf[:n])
			total += uint64(n)
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:       "artifact_unreadable",
				Backup:     backupHex,
				File:       fileName,
				GroupIndex: groupIndex,
				Detail:     readErr.Error(),
			})
			return false, nil
		}
	}
	var gotHash [sha256.Size]byte
	h.Sum(gotHash[:0])
	if gotHash != cut.ArtifactHash {
		ok = false
		report.Findings = append(report.Findings, ScrubFinding{
			Kind:       "artifact_hash_mismatch",
			Backup:     backupHex,
			File:       fileName,
			GroupIndex: groupIndex,
			Detail:     fmt.Sprintf("sha256=%x expected=%x", gotHash[:8], cut.ArtifactHash[:8]),
		})
	}

	// If this flat artifact is a VDBSNAP snapshot artifact, verify its internal
	// LZ4 chunks, footer, and GroupCut binding with bounded memory.
	if ok && magicLen == len(magic) && magic == snapshotArtifactHeaderMagic {
		if _, seekErr := file.Seek(0, io.SeekStart); seekErr != nil {
			return false, seekErr
		}
		return s.verifySnapshot(ctx, file, cut, gotHash, total, ScrubFinding{
			Backup: backupHex, File: fileName, GroupIndex: groupIndex,
		}, "")
	}
	return ok, nil
}

func (s *artifactScrubber) chunkedArtifact(
	ctx context.Context, backupHex string, groupIndex int, recName string, cut GroupCut,
) (bool, error) {
	report := s.report
	rf, err := openBackupRegular(s.root, recName, os.O_RDONLY, 0)
	if err != nil {
		report.Findings = append(report.Findings, ScrubFinding{
			Kind:       "recipe_corrupt",
			Backup:     backupHex,
			File:       recName,
			GroupIndex: groupIndex,
			Detail:     err.Error(),
		})
		return false, nil
	}
	rInfo, statErr := rf.Stat()
	if statErr != nil || rInfo.Size() <= 0 || rInfo.Size() > AbsoluteMaxChunkRecipeBytes {
		_ = rf.Close()
		report.Findings = append(report.Findings, ScrubFinding{
			Kind:       "recipe_corrupt",
			Backup:     backupHex,
			File:       recName,
			GroupIndex: groupIndex,
			Detail:     fmt.Sprintf("invalid recipe size: err=%v", statErr),
		})
		return false, nil
	}
	rawRecipe := make([]byte, rInfo.Size())
	_, readErr := io.ReadFull(rf, rawRecipe)
	closeErr := rf.Close()
	if readErr != nil || closeErr != nil {
		report.Findings = append(report.Findings, ScrubFinding{
			Kind:       "recipe_corrupt",
			Backup:     backupHex,
			File:       recName,
			GroupIndex: groupIndex,
			Detail:     fmt.Sprintf("read recipe: %v", errors.Join(readErr, closeErr)),
		})
		return false, nil
	}
	recipe, recErr := OpenChunkRecipe(rawRecipe)
	if recErr != nil {
		report.Findings = append(report.Findings, ScrubFinding{
			Kind:       "recipe_corrupt",
			Backup:     backupHex,
			File:       recName,
			GroupIndex: groupIndex,
			Detail:     recErr.Error(),
		})
		return false, nil
	}
	if recipe.ArtifactBytes != cut.ArtifactBytes || recipe.ArtifactHash != cut.ArtifactHash {
		report.Findings = append(report.Findings, ScrubFinding{
			Kind:       "recipe_mismatch",
			Backup:     backupHex,
			File:       recName,
			GroupIndex: groupIndex,
			Detail:     fmt.Sprintf("recipe bytes=%d/hash=%x != cut bytes=%d/hash=%x", recipe.ArtifactBytes, recipe.ArtifactHash[:8], cut.ArtifactBytes, cut.ArtifactHash[:8]),
		})
		return false, nil
	}
	if recipe.HasParentRef {
		parentCert, exists := s.certs[recipe.ParentRefDigest]
		if !exists || int(recipe.ParentRefGroupIndex) >= len(parentCert.Groups) {
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:       "missing_parent",
				Backup:     backupHex,
				File:       recName,
				GroupIndex: groupIndex,
				Detail:     fmt.Sprintf("recipe references missing parent %s group %d", digestText(recipe.ParentRefDigest), recipe.ParentRefGroupIndex),
			})
			return false, nil
		}
		parentFlatName, hasParentFlat := s.flatFiles[recipe.ParentRefDigest][int(recipe.ParentRefGroupIndex)]
		if !hasParentFlat {
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:       "missing_artifact",
				Backup:     backupHex,
				File:       recName,
				GroupIndex: groupIndex,
				Detail:     fmt.Sprintf("parent flat artifact for %s group %d missing", digestText(recipe.ParentRefDigest), recipe.ParentRefGroupIndex),
			})
			return false, nil
		}
		return s.flatArtifact(ctx, backupHex, groupIndex, parentFlatName, cut)
	}

	// Stream through every chunk in recipe order using bounded single-chunk
	// buffers, verifying chunk SHA-256 + LZ4 decompression + full artifact SHA-256.
	artHasher := sha256.New()
	var (
		totalRaw uint64
		magic    [8]byte
		magicLen int
		ok       = true
	)
	for chunkIdx, entry := range recipe.Chunks {
		if cause := context.Cause(ctx); cause != nil {
			return false, cause
		}
		counted, seen := s.chunks[entry.ChunkHash]
		if !seen {
			s.chunks[entry.ChunkHash] = false
		}
		addChunkFinding := func(kind, file, detail string) {
			ok = false
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:       kind,
				Backup:     backupHex,
				File:       file,
				GroupIndex: groupIndex,
				ChunkIndex: chunkIdx,
				ChunkHash:  digestText(entry.ChunkHash),
				Detail:     detail,
			})
		}
		cName, exists := s.chunkFiles[entry.ChunkHash]
		if !exists {
			addChunkFinding("missing_chunk", chunkName(entry.ChunkHash),
				fmt.Sprintf("missing chunk %s (group %d chunk %d)", digestText(entry.ChunkHash), groupIndex, chunkIdx))
			continue
		}

		cf, openErr := openBackupRegular(s.root, cName, os.O_RDONLY, 0)
		if openErr != nil {
			addChunkFinding("chunk_unreadable", cName, openErr.Error())
			continue
		}
		cInfo, cStatErr := cf.Stat()
		maxChunkFile := int64(chunkBlobHeaderBytes) + int64(MaxDedupChunkBytes) + int64(chunkBlobTrailerBytes)
		if cStatErr != nil || cInfo.Size() <= 0 || cInfo.Size() > maxChunkFile {
			_ = cf.Close()
			addChunkFinding("chunk_truncated", cName, fmt.Sprintf("chunk file size invalid: err=%v", cStatErr))
			continue
		}
		if uint64(cInfo.Size()) != uint64(entry.StoredBytes) {
			_ = cf.Close()
			kind := "chunk_size_mismatch"
			if uint64(cInfo.Size()) < uint64(entry.StoredBytes) {
				kind = "chunk_truncated"
			}
			addChunkFinding(kind, cName, fmt.Sprintf("chunk %s size=%d expected=%d", digestText(entry.ChunkHash), cInfo.Size(), entry.StoredBytes))
			continue
		}
		s.encoded = chunkReadBuffer(s.encoded, int(entry.StoredBytes))
		_, cReadErr := io.ReadFull(cf, s.encoded)
		cCloseErr := cf.Close()
		if cReadErr != nil || cCloseErr != nil {
			addChunkFinding("chunk_unreadable", cName, fmt.Sprintf("read chunk: %v", errors.Join(cReadErr, cCloseErr)))
			continue
		}
		if err := s.limiter.WaitN(ctx, len(s.encoded)); err != nil {
			return false, err
		}

		rawChunk, hdr, decErr := decodeChunkBlob(s.encoded, entry.ChunkHash, s.decoded)
		if decErr != nil {
			kind := "chunk_checksum_mismatch"
			msg := decErr.Error()
			switch {
			case strings.Contains(msg, "lz4"):
				kind = "chunk_lz4_corrupt"
			case strings.Contains(msg, "truncated") || strings.Contains(msg, "length mismatch"):
				kind = "chunk_truncated"
			case strings.Contains(msg, "raw payload sha256"):
				kind = "chunk_raw_hash_mismatch"
			}
			addChunkFinding(kind, cName, decErr.Error())
			continue
		}
		if hdr.CompressedLZ4() {
			s.decoded = rawChunk
		}
		if hdr.RawBytes != entry.RawBytes {
			addChunkFinding("chunk_size_mismatch", cName, fmt.Sprintf("chunk raw bytes=%d expected=%d", hdr.RawBytes, entry.RawBytes))
			continue
		}
		if !counted {
			s.chunks[entry.ChunkHash] = true
			report.ChunksVerified++
			if hdr.CompressedLZ4() {
				report.ChunkLZ4Verified++
			}
		}
		if magicLen < len(magic) {
			magicLen += copy(magic[magicLen:], rawChunk)
		}
		_, _ = artHasher.Write(rawChunk)
		totalRaw += uint64(len(rawChunk))
	}

	if ok {
		var gotArtHash [sha256.Size]byte
		artHasher.Sum(gotArtHash[:0])
		if totalRaw != cut.ArtifactBytes {
			ok = false
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:       "artifact_size_mismatch",
				Backup:     backupHex,
				File:       recName,
				GroupIndex: groupIndex,
				Detail:     fmt.Sprintf("reconstructed artifact bytes=%d expected=%d", totalRaw, cut.ArtifactBytes),
			})
		} else if gotArtHash != cut.ArtifactHash {
			ok = false
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:       "artifact_hash_mismatch",
				Backup:     backupHex,
				File:       recName,
				GroupIndex: groupIndex,
				Detail:     fmt.Sprintf("reconstructed artifact sha256=%x expected=%x", gotArtHash[:8], cut.ArtifactHash[:8]),
			})
		}
	}

	if ok && magicLen == len(magic) && magic == snapshotArtifactHeaderMagic {
		// The stream borrows the repository root and both chunk buffers.
		stream := &chunkedArtifactReader{
			root: s.root, recipe: recipe, readBuf: s.encoded,
			decompBuf: s.decoded, hasher: sha256.New(),
		}
		valid, err := s.verifySnapshot(ctx, stream, cut, cut.ArtifactHash, totalRaw, ScrubFinding{
			Backup: backupHex, File: recName, GroupIndex: groupIndex,
		}, "reconstructed ")
		s.encoded, s.decoded = stream.readBuf, stream.decompBuf
		return valid, err
	}
	return ok, nil
}

func (s *artifactScrubber) verifySnapshot(
	ctx context.Context, src io.Reader, cut GroupCut, digest [sha256.Size]byte, size uint64,
	finding ScrubFinding, prefix string,
) (bool, error) {
	if s.payload == nil {
		s.payload = make([]byte, 0, replicatedstate.DefaultSnapshotArtifactChunkBytes)
	}
	manifest, err := replicatedstate.VerifySnapshotArtifact(
		ThrottleReader(ctx, src, s.limiter),
		replicatedstate.SnapshotArtifactCallbacks{PayloadBuffer: s.payload},
	)
	if err != nil {
		if cause := context.Cause(ctx); cause != nil {
			return false, cause
		}
		finding.Kind = "artifact_snapshot_corrupt"
		finding.Detail = fmt.Sprintf("%ssnapshot artifact LZ4/chunk verification failed: %v", prefix, err)
	} else {
		derived, cutErr := GroupCutFromVerifiedArtifact(cut.SourceMember, manifest, digest, size)
		if cutErr == nil && derived == cut {
			return true, nil
		}
		finding.Kind = "artifact_snapshot_mismatch"
		finding.Detail = fmt.Sprintf("%ssnapshot manifest cut mismatch: %v", prefix, cutErr)
	}
	s.report.Findings = append(s.report.Findings, finding)
	return false, nil
}
