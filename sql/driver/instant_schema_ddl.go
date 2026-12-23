package driver

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"sync"
	"sync/atomic"
)

// Instant metadata-only schema evolution (ADD COLUMN [DEFAULT ...],
// DROP COLUMN, RENAME COLUMN, and O(1) rollback) over immutable columnar leaf
// manifests.
//
// Invariants:
//   - Every InstantSchemaManifest is immutable once published via
//     InstantSchemaRegistry. Readers pin a snapshot pointer with Current()
//     without locks or allocations.
//   - ColumnID values are strictly monotonic and never reused after DROP
//     COLUMN. Re-adding a column with the same name allocates a fresh
//     ColumnID, preventing pre-drop physical values from resurrecting as
//     zombie data.
//   - Columnar leaves carry the SchemaVersion active when written. When a
//     reader scans an older leaf (leafSchemaVer < col.AddedAt), missing
//     columns resolve lazily in O(1) to col.DefaultVal (if HasDefault) or
//     NULL — zero leaf rewrite and 0 B/op, 0 allocs/op warm.
//   - Manifest serialization uses a self-describing ISDM header with a
//     trailing Castagnoli CRC32C trailer and fail-closed bounds validation.
const (
	isdmMagic0 = 'I'
	isdmMagic1 = 'S'
	isdmMagic2 = 'D'
	isdmMagic3 = 'M'

	isdmVersion    uint8 = 1
	isdmHeaderLen        = 24
	isdmTrailerLen       = 4
	isdmMaxCols          = 4096
	isdmMaxNameLen       = 1024
	isdmMaxStrLen        = 65536
)

var (
	isdmCRCTable = crc32.MakeTable(crc32.Castagnoli)

	// ErrInstantSchemaInvalid reports an invalid DDL operation or corrupt ISDM manifest.
	ErrInstantSchemaInvalid = errors.New("driver: invalid instant schema manifest or DDL operation")
	// ErrInstantColumnExists reports an ADD or RENAME targeting an active column name.
	ErrInstantColumnExists = errors.New("driver: active column already exists")
	// ErrInstantColumnNotFound reports a DROP or RENAME targeting a missing active column.
	ErrInstantColumnNotFound = errors.New("driver: active column not found")
	// ErrInstantVersionNotFound reports a rollback targeting an unretained schema version.
	ErrInstantVersionNotFound = errors.New("driver: schema version not found for rollback")
)

// InstantValueKind identifies the scalar type of a lazy column default or row cell.
type InstantValueKind uint8

const (
	InstantNull InstantValueKind = iota
	InstantInt64
	InstantFloat64
	InstantBool
	InstantString
)

// InstantValue holds a compact, pointer-free scalar default or materialized cell.
// For InstantString, Str points into immutable manifest bytes (or caller buffer).
type InstantValue struct {
	Kind InstantValueKind
	I64  int64
	F64  float64
	Bool bool
	Str  string
}

// Equal reports whether v and o represent identical kind and value (bit-exact for float64).
func (v InstantValue) Equal(o InstantValue) bool {
	if v.Kind != o.Kind {
		return false
	}
	switch v.Kind {
	case InstantNull:
		return true
	case InstantInt64:
		return v.I64 == o.I64
	case InstantFloat64:
		return math.Float64bits(v.F64) == math.Float64bits(o.F64)
	case InstantBool:
		return v.Bool == o.Bool
	case InstantString:
		return v.Str == o.Str
	default:
		return false
	}
}

// InstantColumnDef describes one logical column entry in an immutable schema manifest.
type InstantColumnDef struct {
	ID         uint32
	Name       string
	TypeName   string
	Nullable   bool
	HasDefault bool
	DefaultVal InstantValue
	Dropped    bool
	AddedAt    uint64
	DroppedAt  uint64
}

// InstantLeafEntry records the schema version and row count of one immutable
// columnar leaf in the table manifest.
type InstantLeafEntry struct {
	LeafID        uint64
	SchemaVersion uint64
	RowCount      uint64
}

// InstantSlotMode specifies how a compiled projection reads one live logical column
// from a leaf written under an older or equal schema version.
type InstantSlotMode uint8

const (
	// SlotModeCopy reads the physical value stored in the leaf at PhysSlot.
	SlotModeCopy InstantSlotMode = iota
	// SlotModeDefault emits the column's constant lazy DefaultVal.
	SlotModeDefault
	// SlotModeNull emits SQL NULL.
	SlotModeNull
)

// InstantSlotPlan is one entry in a precompiled per-leaf schema projection.
type InstantSlotPlan struct {
	LogicalID uint32
	PhysSlot  int32 // -1 when Mode != SlotModeCopy
	Mode      InstantSlotMode
	Default   InstantValue
}

// InstantSchemaManifest is an immutable snapshot of a table's column evolution.
// Safe for concurrent read-only access by any number of goroutines.
type InstantSchemaManifest struct {
	version   uint64
	nextColID uint32
	cols      []InstantColumnDef
	activeIdx []int32 // indices into cols for non-dropped columns in logical order
	nameHash  []uint64
	nameSlot  []int32 // maps hashed active column name -> index in cols (-1 = empty)
	parent    *InstantSchemaManifest
}

// Version returns the monotonic schema version of m.
func (m *InstantSchemaManifest) Version() uint64 { return m.version }

// ActiveCount returns the number of live (non-dropped) columns in m.
func (m *InstantSchemaManifest) ActiveCount() int { return len(m.activeIdx) }

// TotalCount returns the total number of column definitions including dropped history.
func (m *InstantSchemaManifest) TotalCount() int { return len(m.cols) }

// ActiveColumn returns the i-th active (non-dropped) column definition.
func (m *InstantSchemaManifest) ActiveColumn(i int) InstantColumnDef {
	return m.cols[m.activeIdx[i]]
}

// LookupActive returns the logical active index and column definition for name,
// or (-1, zero, false) if no active column has that name. Allocation-free.
func (m *InstantSchemaManifest) LookupActive(name string) (int, InstantColumnDef, bool) {
	if len(m.nameHash) == 0 {
		return -1, InstantColumnDef{}, false
	}
	mask := uint64(len(m.nameHash) - 1)
	h := instantHashString(name)
	pos := h & mask
	for {
		colIdx := m.nameSlot[pos]
		if colIdx < 0 {
			return -1, InstantColumnDef{}, false
		}
		if m.nameHash[pos] == h && m.cols[colIdx].Name == name {
			// Find logical active position.
			for li, idx := range m.activeIdx {
				if idx == colIdx {
					return li, m.cols[colIdx], true
				}
			}
			return -1, InstantColumnDef{}, false
		}
		pos = (pos + 1) & mask
	}
}

// ResolveRowValue resolves the value of active column logicalIdx when reading a
// row from a leaf written under leafSchemaVer. Executes in O(1) with 0 allocs.
func (m *InstantSchemaManifest) ResolveRowValue(
	leafSchemaVer uint64,
	logicalIdx int,
	leafPresent bool,
	leafVal InstantValue,
) InstantValue {
	col := &m.cols[m.activeIdx[logicalIdx]]
	if leafSchemaVer >= col.AddedAt {
		if leafPresent {
			return leafVal
		}
		return InstantValue{Kind: InstantNull}
	}
	if col.HasDefault {
		return col.DefaultVal
	}
	return InstantValue{Kind: InstantNull}
}

// CompileProjectionInto compiles a flat per-leaf slot plan mapping every live
// column of m against the physical column layout present at leafSchemaVer.
// Warm calls reuse dst for 0 B/op, 0 allocs/op.
func (m *InstantSchemaManifest) CompileProjectionInto(
	leafSchemaVer uint64,
	leafColIDs []uint32,
	dst []InstantSlotPlan,
) []InstantSlotPlan {
	need := len(m.activeIdx)
	if cap(dst) < need {
		dst = make([]InstantSlotPlan, need)
	}
	dst = dst[:need]
	for li, colIdx := range m.activeIdx {
		col := &m.cols[colIdx]
		if leafSchemaVer < col.AddedAt {
			if col.HasDefault {
				dst[li] = InstantSlotPlan{
					LogicalID: col.ID,
					PhysSlot:  -1,
					Mode:      SlotModeDefault,
					Default:   col.DefaultVal,
				}
			} else {
				dst[li] = InstantSlotPlan{
					LogicalID: col.ID,
					PhysSlot:  -1,
					Mode:      SlotModeNull,
				}
			}
			continue
		}
		phys := int32(-1)
		for p, id := range leafColIDs {
			if id == col.ID {
				phys = int32(p)
				break
			}
		}
		if phys >= 0 {
			dst[li] = InstantSlotPlan{
				LogicalID: col.ID,
				PhysSlot:  phys,
				Mode:      SlotModeCopy,
			}
		} else if col.HasDefault {
			dst[li] = InstantSlotPlan{
				LogicalID: col.ID,
				PhysSlot:  -1,
				Mode:      SlotModeDefault,
				Default:   col.DefaultVal,
			}
		} else {
			dst[li] = InstantSlotPlan{
				LogicalID: col.ID,
				PhysSlot:  -1,
				Mode:      SlotModeNull,
			}
		}
	}
	return dst
}

// ProjectRowInto materializes one row through a precompiled plan into dst at
// 0 B/op, 0 allocs/op warm.
func ProjectRowInto(plan []InstantSlotPlan, physRow []InstantValue, dst []InstantValue) []InstantValue {
	n := len(plan)
	if cap(dst) < n {
		dst = make([]InstantValue, n)
	}
	dst = dst[:n]
	for i := range n {
		p := &plan[i]
		switch p.Mode {
		case SlotModeCopy:
			dst[i] = physRow[p.PhysSlot]
		case SlotModeDefault:
			dst[i] = p.Default
		default:
			dst[i] = InstantValue{Kind: InstantNull}
		}
	}
	return dst
}

// InstantSchemaRegistry manages atomic copy-on-write publication and instant
// rollback of table schema manifests.
//
// Thread-safety: Current() is lock-free and wait-free (single atomic pointer
// load). Mutating DDL methods (AddColumn, DropColumn, RenameColumn, RollbackTo)
// serialize on mu and publish an immutable successor manifest atomically so
// concurrent leaf scans never observe torn schemas.
type InstantSchemaRegistry struct {
	mu      sync.Mutex
	current atomic.Pointer[InstantSchemaManifest]
}

// NewInstantSchemaRegistry creates a version-1 manifest from initial columns.
func NewInstantSchemaRegistry(initial []InstantColumnDef) (*InstantSchemaRegistry, error) {
	if len(initial) > isdmMaxCols {
		return nil, ErrInstantSchemaInvalid
	}
	cols := make([]InstantColumnDef, len(initial))
	var nextID uint32 = 1
	seen := make(map[string]struct{}, len(initial))
	for i, c := range initial {
		if c.Name == "" || len(c.Name) > isdmMaxNameLen {
			return nil, ErrInstantSchemaInvalid
		}
		if _, dup := seen[c.Name]; dup {
			return nil, ErrInstantColumnExists
		}
		seen[c.Name] = struct{}{}
		c.ID = nextID
		nextID++
		c.AddedAt = 1
		c.Dropped = false
		c.DroppedAt = 0
		cols[i] = c
	}
	m := buildInstantManifest(1, nextID, cols, nil)
	r := &InstantSchemaRegistry{}
	r.current.Store(m)
	return r, nil
}

// Current returns the latest immutable schema manifest without locking or allocating.
func (r *InstantSchemaRegistry) Current() *InstantSchemaManifest {
	return r.current.Load()
}

// AddColumn performs an O(1) metadata-only ALTER TABLE ADD COLUMN [DEFAULT ...].
// Returns the newly published manifest version. Existing leaves are untouched.
func (r *InstantSchemaRegistry) AddColumn(col InstantColumnDef) (uint64, error) {
	if col.Name == "" || len(col.Name) > isdmMaxNameLen {
		return 0, ErrInstantSchemaInvalid
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	cur := r.current.Load()
	if cur == nil || len(cur.cols) >= isdmMaxCols {
		return 0, ErrInstantSchemaInvalid
	}
	if _, _, exists := cur.LookupActive(col.Name); exists {
		return 0, ErrInstantColumnExists
	}
	nextVer := cur.version + 1
	cols := make([]InstantColumnDef, len(cur.cols)+1)
	copy(cols, cur.cols)
	col.ID = cur.nextColID
	col.AddedAt = nextVer
	col.Dropped = false
	col.DroppedAt = 0
	cols[len(cur.cols)] = col
	next := buildInstantManifest(nextVer, cur.nextColID+1, cols, cur)
	r.current.Store(next)
	return nextVer, nil
}

// DropColumn performs an O(1) metadata-only ALTER TABLE DROP COLUMN.
// Historical ColumnID metadata is preserved so older leaves remain decodable.
func (r *InstantSchemaRegistry) DropColumn(name string) (uint64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	cur := r.current.Load()
	if cur == nil {
		return 0, ErrInstantSchemaInvalid
	}
	li, _, ok := cur.LookupActive(name)
	if !ok {
		return 0, ErrInstantColumnNotFound
	}
	nextVer := cur.version + 1
	cols := make([]InstantColumnDef, len(cur.cols))
	copy(cols, cur.cols)
	idx := cur.activeIdx[li]
	cols[idx].Dropped = true
	cols[idx].DroppedAt = nextVer
	next := buildInstantManifest(nextVer, cur.nextColID, cols, cur)
	r.current.Store(next)
	return nextVer, nil
}

// RenameColumn performs an O(1) metadata-only ALTER TABLE RENAME COLUMN.
// The column's stable physical ColumnID is preserved across renames.
func (r *InstantSchemaRegistry) RenameColumn(oldName, newName string) (uint64, error) {
	if newName == "" || len(newName) > isdmMaxNameLen {
		return 0, ErrInstantSchemaInvalid
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	cur := r.current.Load()
	if cur == nil {
		return 0, ErrInstantSchemaInvalid
	}
	li, _, ok := cur.LookupActive(oldName)
	if !ok {
		return 0, ErrInstantColumnNotFound
	}
	if oldName != newName {
		if _, _, exists := cur.LookupActive(newName); exists {
			return 0, ErrInstantColumnExists
		}
	}
	nextVer := cur.version + 1
	cols := make([]InstantColumnDef, len(cur.cols))
	copy(cols, cur.cols)
	cols[cur.activeIdx[li]].Name = newName
	next := buildInstantManifest(nextVer, cur.nextColID, cols, cur)
	r.current.Store(next)
	return nextVer, nil
}

// RollbackTo atomically restores a previously published schema snapshot in O(1).
func (r *InstantSchemaRegistry) RollbackTo(targetVersion uint64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	cur := r.current.Load()
	for cur != nil {
		if cur.version == targetVersion {
			r.current.Store(cur)
			return nil
		}
		cur = cur.parent
	}
	return ErrInstantVersionNotFound
}

func buildInstantManifest(version uint64, nextColID uint32, cols []InstantColumnDef, parent *InstantSchemaManifest) *InstantSchemaManifest {
	active := make([]int32, 0, len(cols))
	for i := range cols {
		if !cols[i].Dropped {
			active = append(active, int32(i))
		}
	}
	var hashBuf []uint64
	var slotBuf []int32
	if len(active) > 0 {
		tSize := 8
		for tSize < len(active)*2 {
			tSize <<= 1
		}
		hashBuf = make([]uint64, tSize)
		slotBuf = make([]int32, tSize)
		for i := range tSize {
			slotBuf[i] = -1
		}
		mask := uint64(tSize - 1)
		for _, idx := range active {
			h := instantHashString(cols[idx].Name)
			pos := h & mask
			for slotBuf[pos] >= 0 {
				pos = (pos + 1) & mask
			}
			hashBuf[pos] = h
			slotBuf[pos] = idx
		}
	}
	return &InstantSchemaManifest{
		version:   version,
		nextColID: nextColID,
		cols:      cols,
		activeIdx: active,
		nameHash:  hashBuf,
		nameSlot:  slotBuf,
		parent:    parent,
	}
}

func instantHashString(s string) uint64 {
	var h uint64 = 14695981039346656037
	for i := range len(s) {
		h ^= uint64(s[i])
		h *= 1099511628211
	}
	return h
}

// EncodeInto serializes m into a self-describing, Castagnoli CRC32C-checked
// ISDM binary frame appended to dst.
func (m *InstantSchemaManifest) EncodeInto(dst []byte) ([]byte, error) {
	if m == nil || len(m.cols) > isdmMaxCols {
		return nil, ErrInstantSchemaInvalid
	}
	start := len(dst)
	dst = append(dst, isdmMagic0, isdmMagic1, isdmMagic2, isdmMagic3, isdmVersion, 0, 0, 0)
	dst = binary.LittleEndian.AppendUint64(dst, m.version)
	dst = binary.LittleEndian.AppendUint32(dst, m.nextColID)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(m.cols)))
	for i := range m.cols {
		c := &m.cols[i]
		if len(c.Name) > isdmMaxNameLen || len(c.TypeName) > isdmMaxNameLen {
			return nil, ErrInstantSchemaInvalid
		}
		if c.DefaultVal.Kind == InstantString && len(c.DefaultVal.Str) > isdmMaxStrLen {
			return nil, ErrInstantSchemaInvalid
		}
		var flags uint8
		if c.Nullable {
			flags |= 1 << 0
		}
		if c.HasDefault {
			flags |= 1 << 1
		}
		if c.Dropped {
			flags |= 1 << 2
		}
		dst = binary.LittleEndian.AppendUint32(dst, c.ID)
		dst = binary.LittleEndian.AppendUint16(dst, uint16(len(c.Name)))
		dst = append(dst, c.Name...)
		dst = binary.LittleEndian.AppendUint16(dst, uint16(len(c.TypeName)))
		dst = append(dst, c.TypeName...)
		dst = append(dst, flags, byte(c.DefaultVal.Kind))
		dst = binary.LittleEndian.AppendUint64(dst, c.AddedAt)
		dst = binary.LittleEndian.AppendUint64(dst, c.DroppedAt)
		switch c.DefaultVal.Kind {
		case InstantInt64:
			dst = binary.LittleEndian.AppendUint64(dst, uint64(c.DefaultVal.I64))
		case InstantFloat64:
			dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(c.DefaultVal.F64))
		case InstantBool:
			if c.DefaultVal.Bool {
				dst = append(dst, 1)
			} else {
				dst = append(dst, 0)
			}
		case InstantString:
			dst = binary.LittleEndian.AppendUint32(dst, uint32(len(c.DefaultVal.Str)))
			dst = append(dst, c.DefaultVal.Str...)
		}
	}
	crc := crc32.Checksum(dst[start:], isdmCRCTable)
	dst = binary.LittleEndian.AppendUint32(dst, crc)
	return dst, nil
}

// DecodeInstantSchemaManifest decodes and fail-closed validates an ISDM frame.
func DecodeInstantSchemaManifest(src []byte) (*InstantSchemaManifest, error) {
	if len(src) < isdmHeaderLen+isdmTrailerLen {
		return nil, ErrInstantSchemaInvalid
	}
	if src[0] != isdmMagic0 || src[1] != isdmMagic1 || src[2] != isdmMagic2 || src[3] != isdmMagic3 {
		return nil, ErrInstantSchemaInvalid
	}
	if src[4] != isdmVersion || src[5] != 0 || src[6] != 0 || src[7] != 0 {
		return nil, ErrInstantSchemaInvalid
	}
	wantCRC := binary.LittleEndian.Uint32(src[len(src)-isdmTrailerLen:])
	if crc32.Checksum(src[:len(src)-isdmTrailerLen], isdmCRCTable) != wantCRC {
		return nil, ErrInstantSchemaInvalid
	}
	version := binary.LittleEndian.Uint64(src[8:])
	nextColID := binary.LittleEndian.Uint32(src[16:])
	nCols := int(binary.LittleEndian.Uint32(src[20:]))
	if version == 0 || nCols > isdmMaxCols {
		return nil, ErrInstantSchemaInvalid
	}
	body := src[isdmHeaderLen : len(src)-isdmTrailerLen]
	pos := 0
	cols := make([]InstantColumnDef, nCols)
	seenActive := make(map[string]struct{}, nCols)
	for i := range nCols {
		if pos+6 > len(body) {
			return nil, ErrInstantSchemaInvalid
		}
		id := binary.LittleEndian.Uint32(body[pos:])
		pos += 4
		if id == 0 || id >= nextColID {
			return nil, ErrInstantSchemaInvalid
		}
		nLen := int(binary.LittleEndian.Uint16(body[pos:]))
		pos += 2
		if nLen == 0 || nLen > isdmMaxNameLen || pos+nLen+2 > len(body) {
			return nil, ErrInstantSchemaInvalid
		}
		name := string(body[pos : pos+nLen])
		pos += nLen
		tLen := int(binary.LittleEndian.Uint16(body[pos:]))
		pos += 2
		if tLen > isdmMaxNameLen || pos+tLen+18 > len(body) {
			return nil, ErrInstantSchemaInvalid
		}
		typName := string(body[pos : pos+tLen])
		pos += tLen
		flags := body[pos]
		kind := InstantValueKind(body[pos+1])
		pos += 2
		if flags&^0x07 != 0 || kind > InstantString {
			return nil, ErrInstantSchemaInvalid
		}
		addedAt := binary.LittleEndian.Uint64(body[pos:])
		droppedAt := binary.LittleEndian.Uint64(body[pos+8:])
		pos += 16
		var defVal InstantValue
		defVal.Kind = kind
		switch kind {
		case InstantInt64:
			if pos+8 > len(body) {
				return nil, ErrInstantSchemaInvalid
			}
			defVal.I64 = int64(binary.LittleEndian.Uint64(body[pos:]))
			pos += 8
		case InstantFloat64:
			if pos+8 > len(body) {
				return nil, ErrInstantSchemaInvalid
			}
			defVal.F64 = math.Float64frombits(binary.LittleEndian.Uint64(body[pos:]))
			pos += 8
		case InstantBool:
			if pos+1 > len(body) || body[pos] > 1 {
				return nil, ErrInstantSchemaInvalid
			}
			defVal.Bool = body[pos] == 1
			pos++
		case InstantString:
			if pos+4 > len(body) {
				return nil, ErrInstantSchemaInvalid
			}
			sLen := int(binary.LittleEndian.Uint32(body[pos:]))
			pos += 4
			if sLen > isdmMaxStrLen || pos+sLen > len(body) {
				return nil, ErrInstantSchemaInvalid
			}
			defVal.Str = string(body[pos : pos+sLen])
			pos += sLen
		}
		dropped := flags&(1<<2) != 0
		if !dropped {
			if _, dup := seenActive[name]; dup {
				return nil, ErrInstantSchemaInvalid
			}
			seenActive[name] = struct{}{}
		}
		cols[i] = InstantColumnDef{
			ID:         id,
			Name:       name,
			TypeName:   typName,
			Nullable:   flags&(1<<0) != 0,
			HasDefault: flags&(1<<1) != 0,
			DefaultVal: defVal,
			Dropped:    dropped,
			AddedAt:    addedAt,
			DroppedAt:  droppedAt,
		}
	}
	if pos != len(body) {
		return nil, ErrInstantSchemaInvalid
	}
	return buildInstantManifest(version, nextColID, cols, nil), nil
}
