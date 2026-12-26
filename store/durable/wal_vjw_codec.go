package durable

import (
	"encoding/binary"
	"math"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

type sotaManifestLeaf struct {
	seq      uint64
	minPK    int64
	maxPK    int64
	rows     uint32
	fileSize uint32
	fileCRC  uint32
}

type sotaManifest struct {
	schemaHash    uint64
	checkpointLSN uint64
	nextLeafSeq   uint64
	leaves        []sotaManifestLeaf
}

type sotaVPK1Leaf struct {
	meta sotaManifestLeaf
	raw  []byte
	view storeio.VPK1View
}

func encodeSOTAManifest(m *sotaManifest) []byte {
	total := sotaManifestHdrLen + len(m.leaves)*sotaManifestEntLen + sotaManifestCRCLen
	buf := make([]byte, total)
	buf[0], buf[1], buf[2], buf[3] = sotaManifestMagic0, sotaManifestMagic1, sotaManifestMagic2, sotaManifestMagic3
	buf[4] = sotaManifestVer
	binary.LittleEndian.PutUint64(buf[8:16], m.schemaHash)
	binary.LittleEndian.PutUint64(buf[16:24], m.checkpointLSN)
	binary.LittleEndian.PutUint64(buf[24:32], m.nextLeafSeq)
	binary.LittleEndian.PutUint32(buf[32:36], uint32(len(m.leaves)))
	pos := sotaManifestHdrLen
	for i := range m.leaves {
		l := &m.leaves[i]
		binary.LittleEndian.PutUint64(buf[pos:pos+8], l.seq)
		binary.LittleEndian.PutUint64(buf[pos+8:pos+16], uint64(l.minPK))
		binary.LittleEndian.PutUint64(buf[pos+16:pos+24], uint64(l.maxPK))
		binary.LittleEndian.PutUint32(buf[pos+24:pos+28], l.rows)
		binary.LittleEndian.PutUint32(buf[pos+28:pos+32], l.fileSize)
		binary.LittleEndian.PutUint32(buf[pos+32:pos+36], l.fileCRC)
		pos += sotaManifestEntLen
	}
	crc := storeio.PageChecksum(buf[:pos])
	binary.LittleEndian.PutUint32(buf[pos:pos+4], crc)
	return buf
}

func decodeSOTAManifest(raw []byte, expectedSchemaHash uint64) (sotaManifest, error) {
	var m sotaManifest
	if len(raw) < sotaManifestHdrLen+sotaManifestCRCLen {
		return m, ErrSOTAManifestCorrupt
	}
	if raw[0] != sotaManifestMagic0 || raw[1] != sotaManifestMagic1 || raw[2] != sotaManifestMagic2 || raw[3] != sotaManifestMagic3 {
		return m, ErrSOTAManifestCorrupt
	}
	if raw[4] != sotaManifestVer || raw[5] != 0 || raw[6] != 0 || raw[7] != 0 {
		return m, ErrSOTAManifestCorrupt
	}
	schemaHash := binary.LittleEndian.Uint64(raw[8:16])
	ckptLSN := binary.LittleEndian.Uint64(raw[16:24])
	nextSeq := binary.LittleEndian.Uint64(raw[24:32])
	leafCount := int(binary.LittleEndian.Uint32(raw[32:36]))
	reserved := binary.LittleEndian.Uint32(raw[36:40])
	if reserved != 0 || leafCount < 0 {
		return m, ErrSOTAManifestCorrupt
	}
	wantLen := uint64(sotaManifestHdrLen) + uint64(leafCount)*uint64(sotaManifestEntLen) + uint64(sotaManifestCRCLen)
	if wantLen != uint64(len(raw)) {
		return m, ErrSOTAManifestCorrupt
	}
	end := len(raw) - sotaManifestCRCLen
	if storeio.PageChecksum(raw[:end]) != binary.LittleEndian.Uint32(raw[end:]) {
		return m, ErrSOTAManifestCorrupt
	}
	if expectedSchemaHash != 0 && schemaHash != expectedSchemaHash {
		return m, ErrSOTASchemaMismatch
	}
	leaves := make([]sotaManifestLeaf, leafCount)
	pos := sotaManifestHdrLen
	for i := range leafCount {
		l := sotaManifestLeaf{
			seq:      binary.LittleEndian.Uint64(raw[pos : pos+8]),
			minPK:    int64(binary.LittleEndian.Uint64(raw[pos+8 : pos+16])),
			maxPK:    int64(binary.LittleEndian.Uint64(raw[pos+16 : pos+24])),
			rows:     binary.LittleEndian.Uint32(raw[pos+24 : pos+28]),
			fileSize: binary.LittleEndian.Uint32(raw[pos+28 : pos+32]),
			fileCRC:  binary.LittleEndian.Uint32(raw[pos+32 : pos+36]),
		}
		if l.rows == 0 || l.minPK > l.maxPK {
			return m, ErrSOTAManifestCorrupt
		}
		if i > 0 && l.minPK <= leaves[i-1].maxPK {
			return m, ErrSOTAManifestCorrupt
		}
		leaves[i] = l
		pos += sotaManifestEntLen
	}
	m = sotaManifest{
		schemaHash:    schemaHash,
		checkpointLSN: ckptLSN,
		nextLeafSeq:   nextSeq,
		leaves:        leaves,
	}
	return m, nil
}

// --- Binary Zero-JSON WAL Payload Codec --------------------------------------

func encodeSOTARowPayloadInto(dst []byte, schema storeio.VPK1Schema, row *SOTARow) []byte {
	colCount := len(schema.Cols)
	nullBytes := (colCount + 7) >> 3
	start := len(dst)
	if cap(dst)-start < nullBytes {
		nd := make([]byte, start+nullBytes, max(cap(dst)*2, start+nullBytes+64))
		copy(nd, dst)
		dst = nd
	} else {
		dst = dst[:start+nullBytes]
	}
	bmp := dst[start : start+nullBytes]
	clear(bmp)
	for c := 1; c < colCount; c++ {
		if row.Valid[c] {
			bmp[c>>3] |= 1 << uint(c&7)
		}
	}
	for c := 1; c < colCount; c++ {
		if !row.Valid[c] {
			continue
		}
		switch schema.Cols[c].Kind {
		case storeio.VPK1Int64:
			dst = binary.LittleEndian.AppendUint64(dst, uint64(row.Ints[c]))
		case storeio.VPK1Float64:
			dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(row.Floats[c]))
		case storeio.VPK1Bool:
			if row.Bools[c] {
				dst = append(dst, 1)
			} else {
				dst = append(dst, 0)
			}
		case storeio.VPK1String:
			sLen := row.StrLen[c]
			if sLen < 128 {
				dst = append(dst, byte(sLen))
			} else {
				var varBuf [binary.MaxVarintLen64]byte
				n := binary.PutUvarint(varBuf[:], uint64(sLen))
				dst = append(dst, varBuf[:n]...)
			}
			s := row.StrOff[c]
			dst = append(dst, row.StrBuf[s:s+sLen]...)
		}
	}
	return dst
}

func decodeSOTARowPayloadInto(dst *SOTARow, schema storeio.VPK1Schema, key, val []byte) error {
	if len(key) != 8 {
		return storeio.ErrVJWCorrupt
	}
	pk := int64(binary.LittleEndian.Uint64(key))
	colCount := len(schema.Cols)
	nullBytes := (colCount + 7) >> 3
	if len(val) < nullBytes {
		return storeio.ErrVJWCorrupt
	}
	bmp := val[:nullBytes]
	pos := nullBytes

	dst.Reset()
	dst.Ints[0] = pk
	dst.Valid[0] = true

	for c := 1; c < colCount; c++ {
		if bmp[c>>3]&(1<<uint(c&7)) == 0 {
			continue
		}
		switch schema.Cols[c].Kind {
		case storeio.VPK1Int64:
			if pos+8 > len(val) {
				return storeio.ErrVJWCorrupt
			}
			dst.Ints[c] = int64(binary.LittleEndian.Uint64(val[pos : pos+8]))
			dst.Valid[c] = true
			pos += 8
		case storeio.VPK1Float64:
			if pos+8 > len(val) {
				return storeio.ErrVJWCorrupt
			}
			dst.Floats[c] = math.Float64frombits(binary.LittleEndian.Uint64(val[pos : pos+8]))
			dst.Valid[c] = true
			pos += 8
		case storeio.VPK1Bool:
			if pos+1 > len(val) {
				return storeio.ErrVJWCorrupt
			}
			dst.Bools[c] = val[pos] != 0
			dst.Valid[c] = true
			pos++
		case storeio.VPK1String:
			if pos >= len(val) {
				return storeio.ErrVJWCorrupt
			}
			var sLen uint64
			var n int
			if b := val[pos]; b < 128 {
				sLen = uint64(b)
				n = 1
			} else {
				sLen, n = binary.Uvarint(val[pos:])
				if n <= 0 {
					return storeio.ErrVJWCorrupt
				}
			}
			if sLen > uint64(len(val)-pos-n) {
				return storeio.ErrVJWCorrupt
			}
			pos += n
			off := uint32(len(dst.StrBuf))
			dst.StrBuf = append(dst.StrBuf, val[pos:pos+int(sLen)]...)
			dst.StrOff[c] = off
			dst.StrLen[c] = uint32(sLen)
			dst.Valid[c] = true
			pos += int(sLen)
		}
	}
	if pos != len(val) {
		return storeio.ErrVJWCorrupt
	}
	return nil
}

func validateSOTASchema(schema storeio.VPK1Schema) error {
	if len(schema.Cols) == 0 || len(schema.Cols) > SOTAMaxCols {
		return ErrSOTAInvalidSchema
	}
	if schema.Cols[0].Kind != storeio.VPK1Int64 {
		return ErrSOTAInvalidSchema
	}
	for _, c := range schema.Cols {
		if c.Name == "" {
			return ErrSOTAInvalidSchema
		}
		switch c.Kind {
		case storeio.VPK1Int64, storeio.VPK1Float64, storeio.VPK1Bool, storeio.VPK1String:
		default:
			return ErrSOTAInvalidSchema
		}
	}
	return nil
}

func toInMemSchema(schema storeio.VPK1Schema) store.InMemSchema {
	cols := make([]store.InMemColSpec, len(schema.Cols))
	for i, c := range schema.Cols {
		var k store.InMemColKind
		switch c.Kind {
		case storeio.VPK1Int64:
			k = store.InMemColInt64
		case storeio.VPK1Float64:
			k = store.InMemColFloat64
		case storeio.VPK1Bool:
			k = store.InMemColBool
		case storeio.VPK1String:
			k = store.InMemColDictString
		}
		cols[i] = store.InMemColSpec{Name: c.Name, Kind: k}
	}
	return store.InMemSchema{Cols: cols, PKCol: 0}
}

func writeFileAtomicSync(path string, data []byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	rem := data
	for len(rem) > 0 {
		n, werr := f.Write(rem)
		if werr != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
			return werr
		}
		rem = rem[n:]
	}
	if err := pageio.DataSync(f); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

// Stats returns current disk, row, and WAL counters.
func (e *SOTAEngine) Stats() SOTAEngineStats {
	e.mu.RLock()
	defer e.mu.RUnlock()
	var leafBytes int64
	for i := range e.leaves {
		leafBytes += int64(len(e.leaves[i].raw))
	}
	var mBytes int64
	if fi, err := os.Stat(filepath.Join(e.dir, sotaManifestName)); err == nil {
		mBytes = fi.Size()
	}
	var walBytes = e.walBytes + int64(e.walBufPos)
	var walSyncs uint64
	if e.groupWAL != nil {
		gs := e.groupWAL.Stats()
		walBytes = int64(gs.BytesWritten)
		walSyncs = gs.Syncs
	}
	var hotRows uint64
	if tbl := e.hot.Load(); tbl != nil {
		if snap := tbl.Snapshot(); snap != nil {
			hotRows = snap.Stats().LiveRows
		}
	}
	return SOTAEngineStats{
		HotRows:       hotRows,
		DeltaRows:     uint64(e.delta.pkIndex.live),
		ColdRows:      e.coldCount,
		ColdLeaves:    len(e.leaves),
		LeafBytes:     leafBytes,
		WALBytes:      walBytes,
		ManifestBytes: mBytes,
		TotalDisk:     leafBytes + walBytes + mBytes,
		CheckpointLSN: e.checkpointLSN,
		NextLSN:       e.nextLSN.Load(),
		WALSyncs:      walSyncs,
	}
}

// Close flushes pending buffered WAL frames, stops VJWGroupWAL if active, and
// closes the WAL file handle. Close is idempotent.
func (e *SOTAEngine) Close() error {
	e.walMu.Lock()
	defer e.walMu.Unlock()
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return nil
	}
	e.closed = true
	e.closedFlag.Store(true)
	var firstErr error
	if e.groupWAL != nil {
		if err := e.groupWAL.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		e.groupWAL = nil
	} else if e.walBufPos > 0 {
		if err := e.flushWALBufLocked(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if e.walFile != nil {
		if err := e.walFile.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		e.walFile = nil
	}
	return firstErr
}
