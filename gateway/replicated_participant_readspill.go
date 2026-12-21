package gateway

import (
	"bytes"
	"encoding/binary"
	"hash/maphash"

	"github.com/thesyncim/vibedb/internal/spill"
)

// txnReadLogSpillEntries is the observation count past which a read log
// moves to a scratch file, so a transaction that reads millions of keys
// holds a fixed amount of heap on the participant.
const txnReadLogSpillEntries = 1 << 15

// txnReadSpillRecordBytes is one spilled observation: key ref (region u32,
// length u32, offset u64), value length u64, value digest, then found,
// locked and written bytes, padded.
const txnReadSpillRecordBytes = 64

// Offsets of the flag bytes in a spilled observation.
const (
	spillFoundByte   = 56
	spillLockedByte  = 57
	spillWrittenByte = 58
)

var txnReadSpillSeed = maphash.MakeSeed()

// txnReadSpill is a read log in a scratch file. It is used under the same
// discipline as the heap log: one transaction's operations at a time.
type txnReadSpill struct {
	file   *spill.File
	keys   *spill.Log
	recs   *spill.Array
	index  *spill.Index
	locked uint64
	rec    [txnReadSpillRecordBytes]byte
	err    error
}

func newTxnReadSpill(dir string) (*txnReadSpill, error) {
	file, err := spill.Create(dir)
	if err != nil {
		return nil, err
	}
	return &txnReadSpill{
		file:  file,
		keys:  spill.NewLog(file),
		recs:  spill.NewArray(file, txnReadSpillRecordBytes),
		index: spill.NewIndex(file),
	}, nil
}

func (sp *txnReadSpill) close() {
	if sp != nil {
		_ = sp.file.Close()
	}
}

func (sp *txnReadSpill) len() int { return int(sp.recs.Len()) }

func spillKeyHash(key []byte) uint64 {
	h := maphash.Bytes(txnReadSpillSeed, key)
	if h == 0 {
		h = 1
	}
	return h
}

func (sp *txnReadSpill) keyAt(rec []byte) []byte {
	return sp.keys.Get(spill.Ref{
		Region: binary.LittleEndian.Uint32(rec[0:4]),
		Len:    binary.LittleEndian.Uint32(rec[4:8]),
		Off:    binary.LittleEndian.Uint64(rec[8:16]),
	})
}

func (sp *txnReadSpill) find(key []byte) (uint64, bool) {
	return sp.index.Find(spillKeyHash(key), func(ord uint64) bool {
		return bytes.Equal(sp.keyAt(sp.recs.Get(ord)), key)
	})
}

func decodeSpilledObs(rec []byte) observedKeySnapshot {
	var obs observedKeySnapshot
	obs.length = binary.LittleEndian.Uint64(rec[16:24])
	copy(obs.hash[:], rec[24:56])
	obs.found = rec[spillFoundByte] != 0
	obs.locked = rec[spillLockedByte] != 0
	obs.written = rec[spillWrittenByte] != 0
	return obs
}

func (sp *txnReadSpill) encode(ref spill.Ref, obs observedKeySnapshot) []byte {
	rec := sp.rec[:]
	clear(rec)
	binary.LittleEndian.PutUint32(rec[0:4], ref.Region)
	binary.LittleEndian.PutUint32(rec[4:8], ref.Len)
	binary.LittleEndian.PutUint64(rec[8:16], ref.Off)
	binary.LittleEndian.PutUint64(rec[16:24], obs.length)
	copy(rec[24:56], obs.hash[:])
	if obs.found {
		rec[spillFoundByte] = 1
	}
	if obs.locked {
		rec[spillLockedByte] = 1
	}
	if obs.written {
		rec[spillWrittenByte] = 1
	}
	return rec
}

func (sp *txnReadSpill) lookup(key []byte) (observedKeySnapshot, bool) {
	if sp.err != nil {
		return observedKeySnapshot{}, false
	}
	ord, ok := sp.find(key)
	if !ok {
		return observedKeySnapshot{}, false
	}
	return decodeSpilledObs(sp.recs.Get(ord)), true
}

// put records obs for key. replace overwrites an existing observation;
// otherwise the first observation stands.
func (sp *txnReadSpill) put(key []byte, obs observedKeySnapshot, replace bool) {
	if sp.err != nil {
		return
	}
	if ord, ok := sp.find(key); ok {
		if !replace {
			return
		}
		rec := sp.recs.Get(ord)
		prev := decodeSpilledObs(rec)
		ref := spill.Ref{
			Region: binary.LittleEndian.Uint32(rec[0:4]),
			Len:    binary.LittleEndian.Uint32(rec[4:8]),
			Off:    binary.LittleEndian.Uint64(rec[8:16]),
		}
		obs.written = obs.written || prev.written
		sp.trackLocked(prev.locked, obs.locked)
		sp.err = sp.recs.Set(ord, sp.encode(ref, obs))
		return
	}
	ref, err := sp.keys.Append(key)
	if err != nil {
		sp.err = err
		return
	}
	ord, err := sp.recs.Append(sp.encode(ref, obs))
	if err != nil {
		sp.err = err
		return
	}
	sp.trackLocked(false, obs.locked)
	sp.err = sp.index.Insert(spillKeyHash(key), ord)
}

func (sp *txnReadSpill) trackLocked(was, is bool) {
	switch {
	case is && !was:
		sp.locked++
	case was && !is:
		sp.locked--
	}
}

// unlock clears the locked flag of key, or of every key when key is nil.
func (sp *txnReadSpill) unlock(key []byte) {
	if sp.err != nil || sp.locked == 0 {
		return
	}
	set := func(ord uint64) {
		rec := sp.recs.Get(ord)
		if rec[spillLockedByte] == 0 {
			return
		}
		next := sp.rec[:]
		copy(next, rec)
		next[spillLockedByte] = 0
		sp.locked--
		if err := sp.recs.Set(ord, next); err != nil {
			sp.err = err
		}
	}
	if key != nil {
		if ord, ok := sp.find(key); ok {
			set(ord)
		}
		return
	}
	for ord := uint64(0); ord < sp.recs.Len() && sp.locked > 0; ord++ {
		set(ord)
	}
}

// lockedKeys visits every locked key. The slices are valid during fn.
func (sp *txnReadSpill) lockedKeys(fn func([]byte)) {
	if sp.err != nil || sp.locked == 0 {
		return
	}
	for ord := uint64(0); ord < sp.recs.Len(); ord++ {
		rec := sp.recs.Get(ord)
		if rec[spillLockedByte] != 0 {
			fn(sp.keyAt(rec))
		}
	}
}

// spillLocked moves a heap read log to a scratch file.
func (l *txnReadLog) spillLocked() {
	sp, err := newTxnReadSpill(l.scratchDir)
	if err != nil {
		// The heap form keeps working; the next record retries.
		return
	}
	for i := range l.entries {
		e := &l.entries[i]
		sp.put(l.keyBuf[e.keyOff:e.keyOff+e.keyLen], e.obs, false)
	}
	if sp.err != nil {
		sp.close()
		return
	}
	l.spill = sp
	l.entries, l.keyBuf, l.index = nil, nil, nil
}

// markWritten sets the written flag of key's observation, if any.
func (sp *txnReadSpill) markWritten(key []byte) {
	if sp.err != nil {
		return
	}
	ord, ok := sp.find(key)
	if !ok {
		return
	}
	rec := sp.recs.Get(ord)
	if rec[spillWrittenByte] != 0 {
		return
	}
	next := sp.rec[:]
	copy(next, rec)
	next[spillWrittenByte] = 1
	sp.err = sp.recs.Set(ord, next)
}

// forEach visits every observation in record order. The key is valid
// during fn.
func (sp *txnReadSpill) forEach(fn func(key []byte, obs observedKeySnapshot) error) error {
	if sp.err != nil {
		return sp.err
	}
	for ord := uint64(0); ord < sp.recs.Len(); ord++ {
		rec := sp.recs.Get(ord)
		obs := decodeSpilledObs(rec)
		if err := fn(sp.keyAt(rec), obs); err != nil {
			return err
		}
	}
	return sp.err
}
