package delta

import (
	"errors"
	"io"
)

// BlockIO abstracts random-access durable storage so Replay executes identically
// against real os.File instances and simulated crash-recovery disks.
type BlockIO interface {
	WriteAt(p []byte, off int64) (int, error)
	ReadAt(p []byte, off int64) (int, error)
	Sync() error
	Size() (int64, error)
	Truncate(size int64) error
}

// ReplayResult summarizes deterministic atomic-prefix crash recovery.
type ReplayResult struct {
	LastValidLSN    uint32
	LastValidOffset int64
	RecordsApplied  uint64
	FoldsApplied    uint64
	TruncatedTail   bool
	CorruptTail     bool
}

// Replay scans io from byte offset 0, validates every VDR1 record's framing and
// Castagnoli CRC32C, rebuilds idx for records with LSN >= fromLSN, and invokes
// apply for each valid record. Stops cleanly at the first torn or corrupted tail
// record (atomic prefix recovery) without failing the valid prefix.
func Replay(
	bio BlockIO,
	fromLSN uint32,
	idx *DeltaIndex,
	apply func(rv RecordView) error,
) (ReplayResult, error) {
	if bio == nil {
		return ReplayResult{}, errors.New("delta: nil BlockIO")
	}
	size, err := bio.Size()
	if err != nil {
		return ReplayResult{}, err
	}
	if size <= 0 {
		return ReplayResult{}, nil
	}

	var res ReplayResult
	buf := make([]byte, 0, HeaderSize+MaxPayloadBytes+TrailerSize)
	if size < int64(cap(buf)) {
		buf = buf[:int(size)]
	} else {
		buf = buf[:cap(buf)]
	}

	var off int64
	for off < size {
		rem := size - off
		want := min(int64(cap(buf)), rem)
		window := buf[:int(want)]
		n, rErr := bio.ReadAt(window, off)
		if rErr != nil && !errors.Is(rErr, io.EOF) {
			return res, rErr
		}
		if n == 0 {
			break
		}
		window = window[:n]

		// Drain every complete valid record currently inside window.
		pos := 0
		for pos < len(window) {
			rv, consumed, dErr := DecodeRecordView(window[pos:])
			if errors.Is(dErr, ErrTruncated) {
				// If we are at the real end of the file, this is a torn tail.
				if off+int64(len(window)) >= size {
					res.TruncatedTail = true
					return res, nil
				}
				// Otherwise refill buffer starting at off+pos.
				break
			}
			if dErr != nil {
				res.CorruptTail = true
				return res, nil
			}
			recOff := uint64(off + int64(pos))
			pos += consumed
			if rv.Header.LSN > res.LastValidLSN {
				res.LastValidLSN = rv.Header.LSN
			}
			res.LastValidOffset = off + int64(pos)

			if rv.Header.LSN < fromLSN {
				continue
			}
			if rv.Header.Flags&FlagFoldMarker != 0 {
				if idx != nil {
					idx.DeleteLeaf(rv.Header.LeafID)
				}
				res.FoldsApplied++
			} else {
				if idx != nil {
					keyFP := PayloadKeyFingerprint(rv.Payload)
					if err := idx.Put(rv.Header.LeafID, keyFP, recOff); err != nil {
						return res, err
					}
				}
				res.RecordsApplied++
			}
			if apply != nil {
				if err := apply(rv); err != nil {
					return res, err
				}
			}
		}
		if pos == 0 {
			// Single record exceeded buffer capacity or was torn at EOF.
			res.CorruptTail = true
			return res, nil
		}
		off += int64(pos)
	}
	return res, nil
}

// TruncateToValidTail discards any torn or corrupted tail bytes past
// res.LastValidOffset so subsequent appends start cleanly.
func TruncateToValidTail(bio BlockIO, res ReplayResult) error {
	if !res.TruncatedTail && !res.CorruptTail {
		return nil
	}
	if err := bio.Truncate(res.LastValidOffset); err != nil {
		return err
	}
	return bio.Sync()
}
