package durable

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"github.com/thesyncim/vibedb/internal/pageio"
	"hash/crc32"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibedb/internal/pgfts"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	bp128SidecarMagic0  = 'B'
	bp128SidecarMagic1  = 'P'
	bp128SidecarMagic2  = '1'
	bp128SidecarMagic3  = 'S'
	bp128SidecarVersion = 1
	bp128SidecarHdrLen  = 36
)

// ErrBP128SidecarCorrupt reports a truncated, corrupt, or mismatched BP1S sidecar.
var ErrBP128SidecarCorrupt = errors.New("durable: corrupt BP128 FTS sidecar")

var bp128SidecarCRC = crc32c.Table

// BP128TableHit is one ranked table document returned by BP128TableIndex.
type BP128TableHit struct {
	Key   []byte
	DocID uint32
	Score float32
}

// BP128TableScratch holds reusable search buffers so warm top-K BM25 searches
// execute with 0 B/op, 0 allocs/op.
type BP128TableScratch struct {
	pgftsScratch pgfts.BP128Scratch
	hits         []pgfts.BM25Hit
}

// BP128TableIndex binds an immutable, pointer-free pgfts.BP128Index to a
// table snapshot generation together with a flat, pointer-free (noscan)
// docID -> primary-key arena.
type BP128TableIndex struct {
	generation uint64
	cfg        pgfts.Config
	fieldPath  string
	index      *pgfts.BP128Index
	keyOffs    []uint32 // numDocs + 1
	keyArena   []byte
}

// Generation returns the durable table generation this index reflects.
func (t *BP128TableIndex) Generation() uint64 { return t.generation }

// FieldPath returns the JSON pointer indexed by t ("" means raw document bytes).
func (t *BP128TableIndex) FieldPath() string { return t.fieldPath }

// Index returns the underlying immutable pgfts.BP128Index.
func (t *BP128TableIndex) Index() *pgfts.BP128Index { return t.index }

// NumDocs returns the number of indexed documents.
func (t *BP128TableIndex) NumDocs() int { return len(t.keyOffs) - 1 }

// Key returns the primary key bytes for docID (valid while t is live).
func (t *BP128TableIndex) Key(docID uint32) []byte {
	if t == nil || int(docID)+1 >= len(t.keyOffs) {
		return nil
	}
	return t.keyArena[t.keyOffs[docID]:t.keyOffs[docID+1]]
}

// BP128SidecarPath returns the deterministic sidecar path for (tableFile, fieldPath).
func BP128SidecarPath(tableFile, fieldPath string) string {
	sum := sha256.Sum256([]byte(fieldPath))
	return fmt.Sprintf("%s.bp128.%s", tableFile, hex.EncodeToString(sum[:6]))
}

// BuildBP128TableIndex scans the table's current committed snapshot once via
// RangeRawCurrentBuffer and seals a pointer-free BP128TableIndex.
func BuildBP128TableIndex(c *Table, fieldPath string, cfg pgfts.Config) (*BP128TableIndex, error) {
	if c == nil {
		return nil, errors.New("durable: nil table for BP128 FTS build")
	}
	var ptr vibejson.CompiledPointer
	hasPtr := fieldPath != ""
	if hasPtr {
		var err error
		ptr, err = vibejson.CompilePointer(fieldPath)
		if err != nil {
			return nil, fmt.Errorf("durable: compile BP128 field pointer %q: %w", fieldPath, err)
		}
	}
	gen := c.Generation()
	builder := pgfts.NewBP128Builder(cfg)
	keyOffs := make([]uint32, 1, 256)
	var keyArena []byte
	parser := tinRowParser{typed: c.TypedTupleSchema()}
	typedCol := parser.typed.pathColumn(fieldPath)
	var rowJSON []byte
	var scratch []byte
	_, err := c.RangeRawCurrentBuffer(scratch, func(key, value []byte) error {
		keyArena = append(keyArena, key...)
		keyOffs = append(keyOffs, uint32(len(keyArena)))
		if !hasPtr {
			if IsTypedTuple(value) {
				var err error
				rowJSON, err = AppendVRT1AsCanonicalJSON(rowJSON[:0], parser.typed, value)
				if err != nil {
					return err
				}
				value = rowJSON
			}
			builder.AddDocBytes(value)
			return nil
		}
		if IsTypedTuple(value) {
			text, ok, err := parser.typedText(value, typedCol)
			if err != nil {
				return err
			}
			if !ok {
				builder.AddTSVector(nil)
				return nil
			}
			builder.AddDocBytes(byteview.Bytes(text))
			return nil
		}
		doc, pErr := parser.parse(value)
		if pErr != nil {
			builder.AddTSVector(nil)
			return nil
		}
		cell, found, ptrErr := doc.PointerCompiled(ptr)
		if ptrErr != nil || !found {
			builder.AddTSVector(nil)
			return nil
		}
		text, ok := parser.nodeText(cell)
		if !ok {
			builder.AddTSVector(nil)
			return nil
		}
		builder.AddDocBytes(byteview.Bytes(text))
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &BP128TableIndex{
		generation: gen,
		cfg:        cfg,
		fieldPath:  fieldPath,
		index:      builder.Build(),
		keyOffs:    keyOffs,
		keyArena:   keyArena,
	}, nil
}

// OpenOrBuildBP128TableIndex loads a persisted BP1S+PGB1 sidecar if it matches
// the table's current generation, cfg, and fieldPath and passes strict CRC32C
// validation. Otherwise it cleanly rebuilds from the table snapshot and
// atomically writes the sidecar (falling back to the in-memory index if
// sidecarPath is empty).
func OpenOrBuildBP128TableIndex(c *Table, sidecarPath, fieldPath string, cfg pgfts.Config) (*BP128TableIndex, bool, error) {
	if c == nil {
		return nil, false, errors.New("durable: nil table for BP128 FTS open")
	}
	gen := c.Generation()
	if sidecarPath != "" {
		if raw, err := os.ReadFile(sidecarPath); err == nil {
			if loaded, decErr := DecodeBP128TableIndex(raw, fieldPath, cfg); decErr == nil && loaded.generation == gen {
				return loaded, true, nil
			}
		}
	}
	built, err := BuildBP128TableIndex(c, fieldPath, cfg)
	if err != nil {
		return nil, false, err
	}
	if sidecarPath != "" {
		if err := SaveBP128TableIndex(sidecarPath, built); err != nil {
			return built, false, err
		}
	}
	return built, false, nil
}

// MarshalAppend encodes t into a CRC32C-protected BP1S binary envelope wrapping
// the key arena and PGB1 payload.
func (t *BP128TableIndex) MarshalAppend(dst []byte) []byte {
	pgb1 := t.index.MarshalAppend(nil)
	numDocs := t.index.NumDocs()
	payloadLen := len(t.fieldPath) + (numDocs+1)*4 + len(t.keyArena) + len(pgb1)
	start := len(dst)
	if cap(dst)-start < bp128SidecarHdrLen+payloadLen {
		grown := make([]byte, start, max(cap(dst)*2, start+bp128SidecarHdrLen+payloadLen))
		copy(grown, dst[:start])
		dst = grown
	}
	dst = dst[:start+bp128SidecarHdrLen+payloadLen]
	hdr := dst[start : start+bp128SidecarHdrLen]
	hdr[0], hdr[1], hdr[2], hdr[3] = bp128SidecarMagic0, bp128SidecarMagic1, bp128SidecarMagic2, bp128SidecarMagic3
	hdr[4] = bp128SidecarVersion
	hdr[5] = byte(t.cfg)
	hdr[6], hdr[7] = 0, 0
	binary.LittleEndian.PutUint64(hdr[8:16], t.generation)
	binary.LittleEndian.PutUint32(hdr[16:20], uint32(numDocs))
	binary.LittleEndian.PutUint32(hdr[20:24], uint32(len(t.keyArena)))
	binary.LittleEndian.PutUint32(hdr[24:28], uint32(len(pgb1)))
	binary.LittleEndian.PutUint32(hdr[28:32], uint32(len(t.fieldPath)))
	pos := start + bp128SidecarHdrLen
	pos += copy(dst[pos:], t.fieldPath)
	for _, off := range t.keyOffs {
		binary.LittleEndian.PutUint32(dst[pos:], off)
		pos += 4
	}
	pos += copy(dst[pos:], t.keyArena)
	pos += copy(dst[pos:], pgb1)
	binary.LittleEndian.PutUint32(hdr[32:36], crc32.Checksum(dst[start+bp128SidecarHdrLen:pos], bp128SidecarCRC))
	return dst
}

// DecodeBP128TableIndex strictly validates and decodes a BP1S sidecar buffer.
func DecodeBP128TableIndex(src []byte, wantFieldPath string, wantCfg pgfts.Config) (*BP128TableIndex, error) {
	if len(src) < bp128SidecarHdrLen ||
		src[0] != bp128SidecarMagic0 || src[1] != bp128SidecarMagic1 ||
		src[2] != bp128SidecarMagic2 || src[3] != bp128SidecarMagic3 ||
		src[4] != bp128SidecarVersion || src[6] != 0 || src[7] != 0 {
		return nil, ErrBP128SidecarCorrupt
	}
	cfg := pgfts.Config(src[5])
	if cfg != wantCfg {
		return nil, ErrBP128SidecarCorrupt
	}
	gen := binary.LittleEndian.Uint64(src[8:16])
	numDocs := int(binary.LittleEndian.Uint32(src[16:20]))
	keyArenaLen := int(binary.LittleEndian.Uint32(src[20:24]))
	pgb1Len := int(binary.LittleEndian.Uint32(src[24:28]))
	pathLen := int(binary.LittleEndian.Uint32(src[28:32]))
	wantCRC := binary.LittleEndian.Uint32(src[32:36])
	if numDocs < 0 || keyArenaLen < 0 || pgb1Len < 0 || pathLen < 0 {
		return nil, ErrBP128SidecarCorrupt
	}
	payloadLen := uint64(pathLen) + uint64(numDocs+1)*4 + uint64(keyArenaLen) + uint64(pgb1Len)
	if uint64(len(src)-bp128SidecarHdrLen) != payloadLen {
		return nil, ErrBP128SidecarCorrupt
	}
	if crc32.Checksum(src[bp128SidecarHdrLen:], bp128SidecarCRC) != wantCRC {
		return nil, ErrBP128SidecarCorrupt
	}
	pos := bp128SidecarHdrLen
	fieldPath := string(src[pos : pos+pathLen])
	if fieldPath != wantFieldPath {
		return nil, ErrBP128SidecarCorrupt
	}
	pos += pathLen
	keyOffs := make([]uint32, numDocs+1)
	for i := range keyOffs {
		keyOffs[i] = binary.LittleEndian.Uint32(src[pos:])
		pos += 4
		if i > 0 && keyOffs[i] < keyOffs[i-1] {
			return nil, ErrBP128SidecarCorrupt
		}
	}
	if keyOffs[0] != 0 || int(keyOffs[numDocs]) != keyArenaLen {
		return nil, ErrBP128SidecarCorrupt
	}
	keyArena := make([]byte, keyArenaLen)
	pos += copy(keyArena, src[pos:pos+keyArenaLen])
	pgb1Idx, err := pgfts.UnmarshalBP128Index(src[pos : pos+pgb1Len])
	if err != nil || pgb1Idx.NumDocs() != numDocs || pgb1Idx.Config() != cfg {
		return nil, ErrBP128SidecarCorrupt
	}
	return &BP128TableIndex{
		generation: gen,
		cfg:        cfg,
		fieldPath:  wantFieldPath,
		index:      pgb1Idx,
		keyOffs:    keyOffs,
		keyArena:   keyArena,
	}, nil
}

// SaveBP128TableIndex atomically writes t to path (temp file + fsync + rename).
func SaveBP128TableIndex(path string, t *BP128TableIndex) error {
	if t == nil || t.index == nil {
		return ErrBP128SidecarCorrupt
	}
	data := t.MarshalAppend(nil)
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".bp128-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := pageio.DataSync(tmp); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}

// SearchBP128TopKInto runs exact boolean BM25 top-K scoring against t and
// resolves primary keys without heap allocations on warm calls.
// Returns handled=false for unsupported query shapes (phrases, weights, prefixes)
// so callers fall back cleanly.
func (t *BP128TableIndex) SearchBP128TopKInto(
	q *pgfts.TSQuery,
	k int,
	dst []BP128TableHit,
	sc *BP128TableScratch,
) ([]BP128TableHit, bool, error) {
	return t.searchInto(q, k, nil, dst, sc)
}

// SearchBP128GlobalTopKInto runs exact cluster-wide BM25 top-K scoring against t.
func (t *BP128TableIndex) SearchBP128GlobalTopKInto(
	q *pgfts.TSQuery,
	k int,
	global *pgfts.BP128GlobalParams,
	dst []BP128TableHit,
	sc *BP128TableScratch,
) ([]BP128TableHit, bool, error) {
	return t.searchInto(q, k, global, dst, sc)
}

func (t *BP128TableIndex) searchInto(
	q *pgfts.TSQuery,
	k int,
	global *pgfts.BP128GlobalParams,
	dst []BP128TableHit,
	sc *BP128TableScratch,
) ([]BP128TableHit, bool, error) {
	if t == nil || t.index == nil {
		return dst[:0], false, nil
	}
	if sc == nil {
		var local BP128TableScratch
		sc = &local
	}
	var (
		raw     []pgfts.BM25Hit
		handled bool
		err     error
	)
	if global != nil {
		raw, handled, err = t.index.SearchBM25GlobalInto(q, k, global, sc.hits[:0], &sc.pgftsScratch)
	} else {
		raw, handled, err = t.index.SearchBM25ExactInto(q, k, sc.hits[:0], &sc.pgftsScratch)
	}
	sc.hits = raw
	if err != nil || !handled {
		return dst[:0], handled, err
	}
	if cap(dst) < len(raw) {
		dst = make([]BP128TableHit, len(raw))
	} else {
		dst = dst[:len(raw)]
	}
	for i, h := range raw {
		dst[i] = BP128TableHit{
			Key:   t.keyArena[t.keyOffs[h.DocID]:t.keyOffs[h.DocID+1]],
			DocID: h.DocID,
			Score: h.Score,
		}
	}
	return dst, true, nil
}
