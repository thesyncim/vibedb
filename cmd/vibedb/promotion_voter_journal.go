//go:build !norepl

package main

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/snapshot"
)

// Alternate between separate pages. A torn write cannot erase the
// preceding synced checkpoint. No journal entry can authorize SQL.
const voterSlotStride = 4096

type voterJournal struct {
	file     *os.File
	identity [32]byte
	last     snapshot.Position
	slot     int64
	sealed   bool // no more advances once an idle probe establishes ownership
}

func (j *voterJournal) checksum(data []byte) [32]byte {
	var b [72]byte
	copy(b[:32], j.identity[:])
	copy(b[32:], data)
	return sha256.Sum256(b[:])
}

func openVoterJournal(job dbimage.Job, manifest [32]byte, number int, name string, resume bool) (*voterJournal, error) {
	seed, err := snapshot.ParsePosition(job.Online)
	if err != nil {
		return nil, err
	}
	hash := sha256.New()
	hash.Write([]byte("vibedb-voter-v1"))
	hash.Write([]byte{byte(number)})
	hash.Write(manifest[:])
	hash.Write([]byte(job.ID))
	hash.Write([]byte(job.Online))
	hash.Write([]byte{0})
	hash.Write([]byte(name))
	j := &voterJournal{}
	hash.Sum(j.identity[:0])
	path := filepath.Join(job.Root, dbimage.Directory, "receiver")
	info, err := os.Lstat(path)
	if !resume && errors.Is(err, os.ErrNotExist) {
		// Publish the first valid slot atomically. A crash before the
		// rename must not leave an empty journal blocking supervised retry.
		first := j.encode(seed)
		if err = dbimage.Replace(path, first[:]); err != nil {
			return nil, err
		}
		info, err = os.Lstat(path)
	}
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || !privateVoterFile(info) || info.Size() > voterSlotStride+72 {
		return nil, errors.New("invalid voter journal file")
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	actual, err := f.Stat()
	if err != nil || !os.SameFile(info, actual) || !privateVoterFile(actual) {
		f.Close()
		return nil, errors.Join(err, errors.New("voter journal changed"))
	}
	j.file = f
	ok := false
	defer func() {
		if !ok {
			f.Close()
		}
	}()
	for _, offset := range []int64{0, voterSlotStride} {
		var raw [72]byte
		_, err = f.ReadAt(raw[:], offset)
		if err == io.EOF {
			continue
		}
		if err != nil {
			return nil, err
		}
		if j.checksum(raw[:40]) != [32]byte(raw[40:]) {
			continue
		}
		pos := snapshot.Position{Base: seed.Base, End: int64(binary.BigEndian.Uint64(raw[:8])), Digest: [32]byte(raw[8:40])}
		if pos.End < seed.End || pos.End == seed.End && pos != seed || pos.End == j.last.End && j.last.Base != "" && pos != j.last {
			return nil, errors.New("invalid voter journal position")
		}
		if j.last.Base == "" || pos.End > j.last.End {
			j.last, j.slot = pos, offset
		}
	}
	if j.last.Base == "" {
		return nil, errors.New("missing or mismatched voter checkpoint")
	}

	// A prior receiver may have died after WriteAt but before Sync.
	if resume {
		if err = f.Sync(); err != nil {
			return nil, err
		}
	}
	if err = dbimage.SyncDir(filepath.Dir(path)); err != nil {
		return nil, err
	}
	ok = true
	return j, nil
}

func (j *voterJournal) save(p snapshot.Position) error {
	if j.last.Base != "" {
		if j.last == p {
			return nil
		}
		if j.last.Base != p.Base || p.End <= j.last.End {
			return errors.New("regressing durable voter checkpoint")
		}
	}
	if j.sealed {
		return errors.New("checkpoint after ledger activation")
	}
	raw := j.encode(p)
	offset := voterSlotStride - j.slot
	if _, e := j.file.WriteAt(raw[:], offset); e != nil {
		return e
	}
	if e := j.file.Sync(); e != nil {
		return e
	}
	j.last, j.slot = p, offset
	return nil
}

func (j *voterJournal) encode(p snapshot.Position) [72]byte {
	var raw [72]byte
	binary.BigEndian.PutUint64(raw[:8], uint64(p.End))
	copy(raw[8:40], p.Digest[:])
	sum := j.checksum(raw[:40])
	copy(raw[40:], sum[:])
	return raw
}
