package seglog

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"os"
)

func (e *Engine) acquireReaderLocked(segmentID uint64) (*segmentReader, ReadLease, bool) {
	reader, ok := e.acquireReaderRefLocked(segmentID)
	if !ok {
		return nil, ReadLease{}, false
	}
	return reader, ReadLease{state: &readLeaseState{reader: reader, engine: e}}, true
}

func decodeRunDirectory(src []byte, count uint64) ([]sealedGroupRun, error) {
	return decodeRunDirectoryInto(src, count, nil)
}

func decodeWaveFrame(frame []byte, expectedSequence uint64) (WaveID, [32]byte, []ReadyBatch, error) {
	return decodeWaveFrameForEngine(frame, expectedSequence, nil)
}

func marshalMetadataSlot(dst []byte, slot metadataSlot, key [32]byte) error {
	if key == ([32]byte{}) {
		return ErrBounds
	}
	var sum [32]byte
	return marshalMetadataSlotMAC(dst, slot, hmac.New(sha256.New, key[:]), &sum)
}

func openEngine(dir string, startupSync func(*os.File) error, logID [16]byte, key [32]byte) (*Engine, error) {
	return openEngineAuthenticated(dir, startupSync, logID, key)
}

func reclaimThresholdReached(count, limit int, bytes, capacity uint64) bool {
	return reclaimThresholdReachedWithMinimum(count, limit, bytes, capacity, reclaimMinSegments)
}

func sealedTopMAC(key [32]byte, logID [16]byte, segmentID, generation uint64, header, directory []byte) [32]byte {
	mac := hmac.New(sha256.New, key[:])
	_, _ = mac.Write(sealedTopDomain)
	var context [32]byte
	copy(context[:16], logID[:])
	binary.LittleEndian.PutUint64(context[16:24], segmentID)
	binary.LittleEndian.PutUint64(context[24:32], generation)
	_, _ = mac.Write(context[:])
	_, _ = mac.Write(header)
	_, _ = mac.Write(directory)
	var result [32]byte
	_ = mac.Sum(result[:0])
	return result
}
