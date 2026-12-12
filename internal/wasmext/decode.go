package wasmext

import (
	"encoding/binary"
	"fmt"
	"unicode/utf8"
)

const (
	wasmMagic   uint32 = 0x6D736100 // "\x00asm" little-endian
	wasmVersion uint32 = 1
)

type binReader struct {
	buf     []byte
	pos     int
	section SectionID
}

func (r *binReader) remaining() int {
	return len(r.buf) - r.pos
}

func (r *binReader) errf(format string, args ...any) error {
	return &DecodeError{
		Section: r.section,
		Offset:  r.pos,
		Message: fmt.Sprintf(format, args...),
	}
}

func (r *binReader) readByte() (byte, error) {
	if r.pos >= len(r.buf) {
		return 0, r.errf("unexpected EOF")
	}
	b := r.buf[r.pos]
	r.pos++
	return b, nil
}

func (r *binReader) readBytes(n int) ([]byte, error) {
	if n < 0 || n > r.remaining() {
		return nil, r.errf("unexpected EOF reading %d bytes", n)
	}
	out := r.buf[r.pos : r.pos+n]
	r.pos += n
	return out, nil
}

func (r *binReader) readU32LE() (uint32, error) {
	b, err := r.readBytes(4)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint32(b), nil
}

func (r *binReader) readU64LE() (uint64, error) {
	b, err := r.readBytes(8)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint64(b), nil
}

// readVarU32 reads an unsigned LEB128 32-bit integer (at most 5 bytes per WASM spec).
func (r *binReader) readVarU32() (uint32, error) {
	var result uint32
	var shift uint
	for i := 0; i < 5; i++ {
		b, err := r.readByte()
		if err != nil {
			return 0, err
		}
		if i == 4 && b >= 0x10 {
			return 0, r.errf("varuint32 overflow (byte 5 = 0x%02x)", b)
		}
		result |= uint32(b&0x7F) << shift
		if b&0x80 == 0 {
			return result, nil
		}
		shift += 7
	}
	return 0, r.errf("varuint32 too long")
}

// readVarI32 reads a signed LEB128 32-bit integer (at most 5 bytes per WASM spec).
func (r *binReader) readVarI32() (int32, error) {
	var result int32
	var shift uint
	for i := 0; i < 5; i++ {
		b, err := r.readByte()
		if err != nil {
			return 0, err
		}
		if i == 4 {
			// Upper unused bits must match sign bit (bit 3 of the 5th byte).
			if b&0x80 != 0 {
				return 0, r.errf("varint32 too long")
			}
			sign := b & 0x08
			upper := b & 0x70
			if (sign == 0 && upper != 0) || (sign != 0 && upper != 0x70) {
				return 0, r.errf("varint32 overflow (byte 5 = 0x%02x)", b)
			}
		}
		result |= int32(b&0x7F) << shift
		shift += 7
		if b&0x80 == 0 {
			if shift < 32 && (b&0x40) != 0 {
				result |= -1 << shift
			}
			return result, nil
		}
	}
	return 0, r.errf("varint32 too long")
}

// readVarI33 reads a signed 33-bit LEB128 block type (at most 5 bytes).
func (r *binReader) readVarI33() (int64, error) {
	var result int64
	var shift uint
	for i := 0; i < 5; i++ {
		b, err := r.readByte()
		if err != nil {
			return 0, err
		}
		if i == 4 {
			if b&0x80 != 0 {
				return 0, r.errf("varint33 too long")
			}
			sign := b & 0x10
			upper := b & 0x60
			if (sign == 0 && upper != 0) || (sign != 0 && upper != 0x60) {
				return 0, r.errf("varint33 overflow (byte 5 = 0x%02x)", b)
			}
		}
		result |= int64(b&0x7F) << shift
		shift += 7
		if b&0x80 == 0 {
			if shift < 64 && (b&0x40) != 0 {
				result |= -1 << shift
			}
			return result, nil
		}
	}
	return 0, r.errf("varint33 too long")
}

// readVarI64 reads a signed LEB128 64-bit integer (at most 10 bytes per WASM spec).
func (r *binReader) readVarI64() (int64, error) {
	var result int64
	var shift uint
	for i := 0; i < 10; i++ {
		b, err := r.readByte()
		if err != nil {
			return 0, err
		}
		if i == 9 {
			if b&0x80 != 0 {
				return 0, r.errf("varint64 too long")
			}
			// Only bit 0 is valid; bits 1..6 must match bit 0.
			if b != 0x00 && b != 0x7F {
				return 0, r.errf("varint64 overflow (byte 10 = 0x%02x)", b)
			}
		}
		result |= int64(b&0x7F) << shift
		shift += 7
		if b&0x80 == 0 {
			if shift < 64 && (b&0x40) != 0 {
				result |= -1 << shift
			}
			return result, nil
		}
	}
	return 0, r.errf("varint64 too long")
}

func (r *binReader) readName() (string, error) {
	n, err := r.readVarU32()
	if err != nil {
		return "", err
	}
	if uint64(n) > uint64(r.remaining()) {
		return "", r.errf("name length %d exceeds remaining bytes %d", n, r.remaining())
	}
	raw, err := r.readBytes(int(n))
	if err != nil {
		return "", err
	}
	if !utf8.Valid(raw) {
		return "", r.errf("invalid UTF-8 in name")
	}
	return string(raw), nil
}

func (r *binReader) readValType() (ValType, error) {
	b, err := r.readByte()
	if err != nil {
		return 0, err
	}
	vt := ValType(b)
	if !vt.Valid() {
		return 0, r.errf("invalid value type 0x%02x", b)
	}
	return vt, nil
}

func (r *binReader) readLimits(maxAllowed uint32) (Limits, error) {
	flags, err := r.readByte()
	if err != nil {
		return Limits{}, err
	}
	if flags != 0x00 && flags != 0x01 {
		return Limits{}, r.errf("invalid limits flags 0x%02x", flags)
	}
	minVal, err := r.readVarU32()
	if err != nil {
		return Limits{}, err
	}
	if minVal > maxAllowed {
		return Limits{}, r.errf("limits min %d exceeds maximum %d", minVal, maxAllowed)
	}
	lim := Limits{Min: minVal}
	if flags == 0x01 {
		maxVal, err := r.readVarU32()
		if err != nil {
			return Limits{}, err
		}
		if maxVal > maxAllowed {
			return Limits{}, r.errf("limits max %d exceeds maximum %d", maxVal, maxAllowed)
		}
		if minVal > maxVal {
			return Limits{}, r.errf("limits min %d > max %d", minVal, maxVal)
		}
		lim.Max = maxVal
		lim.HasMax = true
	}
	return lim, nil
}

func (r *binReader) readTableType() (TableType, error) {
	elem, err := r.readByte()
	if err != nil {
		return TableType{}, err
	}
	if elem != 0x70 { // funcref
		return TableType{}, r.errf("unsupported table element type 0x%02x", elem)
	}
	lim, err := r.readLimits(maxDecodeTableElems)
	if err != nil {
		return TableType{}, err
	}
	return TableType{ElemType: elem, Limits: lim}, nil
}

func (r *binReader) readMemoryType() (MemoryType, error) {
	lim, err := r.readLimits(65536)
	if err != nil {
		return MemoryType{}, err
	}
	return MemoryType{Limits: lim}, nil
}

func (r *binReader) readGlobalType() (GlobalType, error) {
	vt, err := r.readValType()
	if err != nil {
		return GlobalType{}, err
	}
	mut, err := r.readByte()
	if err != nil {
		return GlobalType{}, err
	}
	if mut != 0x00 && mut != 0x01 {
		return GlobalType{}, r.errf("invalid global mutability byte 0x%02x", mut)
	}
	return GlobalType{ValType: vt, Mutable: mut == 0x01}, nil
}

func (r *binReader) readConstExpr() (constExpr, error) {
	op, err := r.readByte()
	if err != nil {
		return constExpr{}, err
	}
	var ce constExpr
	ce.op = op
	switch op {
	case 0x41: // i32.const
		v, err := r.readVarI32()
		if err != nil {
			return constExpr{}, err
		}
		ce.val = uint64(uint32(v))
	case 0x42: // i64.const
		v, err := r.readVarI64()
		if err != nil {
			return constExpr{}, err
		}
		ce.val = uint64(v)
	case 0x43: // f32.const
		v, err := r.readU32LE()
		if err != nil {
			return constExpr{}, err
		}
		ce.val = uint64(v)
	case 0x44: // f64.const
		v, err := r.readU64LE()
		if err != nil {
			return constExpr{}, err
		}
		ce.val = v
	case 0x23: // global.get
		idx, err := r.readVarU32()
		if err != nil {
			return constExpr{}, err
		}
		ce.globalID = idx
	default:
		return constExpr{}, r.errf("unsupported constant expression opcode 0x%02x", op)
	}
	end, err := r.readByte()
	if err != nil {
		return constExpr{}, err
	}
	if end != 0x0B {
		return constExpr{}, r.errf("expected end (0x0b) after constant expression, got 0x%02x", end)
	}
	return ce, nil
}

func sectionRank(id SectionID) (int, bool) {
	switch id {
	case SectionType:
		return 1, true
	case SectionImport:
		return 2, true
	case SectionFunction:
		return 3, true
	case SectionTable:
		return 4, true
	case SectionMemory:
		return 5, true
	case SectionGlobal:
		return 6, true
	case SectionExport:
		return 7, true
	case SectionStart:
		return 8, true
	case SectionElement:
		return 9, true
	case SectionDataCount:
		return 10, true // Per bulk-memory spec, DataCount precedes Code.
	case SectionCode:
		return 11, true
	case SectionData:
		return 12, true
	default:
		return 0, false
	}
}

// decodeModule parses a WebAssembly binary into a structured parsedModule.
func decodeModule(raw []byte) (*parsedModule, error) {
	r := binReader{buf: raw}
	if len(raw) < 8 {
		return nil, r.errf("binary too short (%d bytes)", len(raw))
	}
	magic, err := r.readU32LE()
	if err != nil || magic != wasmMagic {
		return nil, r.errf("invalid wasm magic header")
	}
	ver, err := r.readU32LE()
	if err != nil || ver != wasmVersion {
		return nil, r.errf("unsupported wasm version %d", ver)
	}

	m := &parsedModule{}
	lastRank := 0

	for r.remaining() > 0 {
		secByte, err := r.readByte()
		if err != nil {
			return nil, err
		}
		secID := SectionID(secByte)
		r.section = secID

		secSize, err := r.readVarU32()
		if err != nil {
			return nil, err
		}
		if uint64(secSize) > uint64(r.remaining()) {
			return nil, r.errf("section %d size %d exceeds remaining %d bytes", secID, secSize, r.remaining())
		}
		secPayload, err := r.readBytes(int(secSize))
		if err != nil {
			return nil, err
		}

		if secID == SectionCustom {
			// Custom sections must still contain a valid UTF-8 name per WASM spec.
			sr := binReader{buf: secPayload, section: SectionCustom}
			if _, err := sr.readName(); err != nil {
				return nil, err
			}
			continue
		}

		rank, ok := sectionRank(secID)
		if !ok {
			return nil, r.errf("unknown section id %d", secID)
		}
		if rank <= lastRank {
			return nil, r.errf("section %d out of order or duplicated", secID)
		}
		lastRank = rank

		sr := binReader{buf: secPayload, section: secID}
		if err := decodeSection(&sr, secID, m); err != nil {
			return nil, err
		}
		if sr.remaining() != 0 {
			return nil, sr.errf("section %d has %d trailing bytes", secID, sr.remaining())
		}
	}

	if len(m.funcTypeIdxs) != len(m.codes) {
		return nil, &DecodeError{
			Section: SectionCode,
			Message: fmt.Sprintf("function section count (%d) != code section count (%d)", len(m.funcTypeIdxs), len(m.codes)),
		}
	}
	if m.hasDataCount && uint32(len(m.data)) != m.dataCount {
		return nil, &DecodeError{
			Section: SectionData,
			Message: fmt.Sprintf("data count (%d) != data section length (%d)", m.dataCount, len(m.data)),
		}
	}
	return m, nil
}

func decodeSection(r *binReader, secID SectionID, m *parsedModule) error {
	switch secID {
	case SectionType:
		return decodeTypeSection(r, m)
	case SectionImport:
		return decodeImportSection(r, m)
	case SectionFunction:
		return decodeFunctionSection(r, m)
	case SectionTable:
		return decodeTableSection(r, m)
	case SectionMemory:
		return decodeMemorySection(r, m)
	case SectionGlobal:
		return decodeGlobalSection(r, m)
	case SectionExport:
		return decodeExportSection(r, m)
	case SectionStart:
		idx, err := r.readVarU32()
		if err != nil {
			return err
		}
		m.hasStart = true
		m.startFuncIdx = idx
		return nil
	case SectionElement:
		return decodeElementSection(r, m)
	case SectionDataCount:
		cnt, err := r.readVarU32()
		if err != nil {
			return err
		}
		if cnt > maxDecodeDataSegments {
			return r.errf("data count %d exceeds cap %d", cnt, maxDecodeDataSegments)
		}
		m.hasDataCount = true
		m.dataCount = cnt
		return nil
	case SectionCode:
		return decodeCodeSection(r, m)
	case SectionData:
		return decodeDataSection(r, m)
	default:
		return r.errf("unhandled section %d", secID)
	}
}

func decodeTypeSection(r *binReader, m *parsedModule) error {
	count, err := r.readVarU32()
	if err != nil {
		return err
	}
	if count > maxDecodeTypes {
		return r.errf("type count %d exceeds cap %d", count, maxDecodeTypes)
	}
	m.types = make([]FuncType, count)
	for i := uint32(0); i < count; i++ {
		form, err := r.readByte()
		if err != nil {
			return err
		}
		if form != 0x60 {
			return r.errf("invalid function type form 0x%02x", form)
		}
		nParams, err := r.readVarU32()
		if err != nil {
			return err
		}
		if nParams > maxDecodeParams {
			return r.errf("param count %d exceeds cap %d", nParams, maxDecodeParams)
		}
		var params []ValType
		if nParams > 0 {
			params = make([]ValType, nParams)
			for j := uint32(0); j < nParams; j++ {
				vt, err := r.readValType()
				if err != nil {
					return err
				}
				params[j] = vt
			}
		}
		nResults, err := r.readVarU32()
		if err != nil {
			return err
		}
		if nResults > maxDecodeResults {
			return r.errf("result count %d exceeds cap %d", nResults, maxDecodeResults)
		}
		var results []ValType
		if nResults > 0 {
			results = make([]ValType, nResults)
			for j := uint32(0); j < nResults; j++ {
				vt, err := r.readValType()
				if err != nil {
					return err
				}
				results[j] = vt
			}
		}
		m.types[i] = FuncType{Params: params, Results: results}
	}
	return nil
}

func decodeImportSection(r *binReader, m *parsedModule) error {
	count, err := r.readVarU32()
	if err != nil {
		return err
	}
	if count > maxDecodeImports {
		return r.errf("import count %d exceeds cap %d", count, maxDecodeImports)
	}
	m.imports = make([]ImportDesc, count)
	for i := uint32(0); i < count; i++ {
		modName, err := r.readName()
		if err != nil {
			return err
		}
		fieldName, err := r.readName()
		if err != nil {
			return err
		}
		kindByte, err := r.readByte()
		if err != nil {
			return err
		}
		imp := ImportDesc{
			Module: modName,
			Name:   fieldName,
			Kind:   ExternKind(kindByte),
		}
		switch imp.Kind {
		case ExternFunc:
			idx, err := r.readVarU32()
			if err != nil {
				return err
			}
			imp.TypeIdx = idx
			m.importedFuncs++
		case ExternTable:
			tt, err := r.readTableType()
			if err != nil {
				return err
			}
			imp.TableType = tt
		case ExternMemory:
			mt, err := r.readMemoryType()
			if err != nil {
				return err
			}
			imp.MemoryType = mt
		case ExternGlobal:
			gt, err := r.readGlobalType()
			if err != nil {
				return err
			}
			imp.GlobalType = gt
		default:
			return r.errf("invalid import kind 0x%02x", kindByte)
		}
		m.imports[i] = imp
	}
	return nil
}

func decodeFunctionSection(r *binReader, m *parsedModule) error {
	count, err := r.readVarU32()
	if err != nil {
		return err
	}
	if count > maxDecodeFuncs {
		return r.errf("function count %d exceeds cap %d", count, maxDecodeFuncs)
	}
	m.funcTypeIdxs = make([]uint32, count)
	for i := uint32(0); i < count; i++ {
		idx, err := r.readVarU32()
		if err != nil {
			return err
		}
		m.funcTypeIdxs[i] = idx
	}
	return nil
}

func decodeTableSection(r *binReader, m *parsedModule) error {
	count, err := r.readVarU32()
	if err != nil {
		return err
	}
	if count > 1 {
		return r.errf("multiple tables (%d) not supported in wasm 1.0", count)
	}
	m.tables = make([]TableType, count)
	for i := uint32(0); i < count; i++ {
		tt, err := r.readTableType()
		if err != nil {
			return err
		}
		m.tables[i] = tt
	}
	return nil
}

func decodeMemorySection(r *binReader, m *parsedModule) error {
	count, err := r.readVarU32()
	if err != nil {
		return err
	}
	if count > 1 {
		return r.errf("multiple memories (%d) not supported in wasm 1.0", count)
	}
	m.memories = make([]MemoryType, count)
	for i := uint32(0); i < count; i++ {
		mt, err := r.readMemoryType()
		if err != nil {
			return err
		}
		m.memories[i] = mt
	}
	return nil
}

func decodeGlobalSection(r *binReader, m *parsedModule) error {
	count, err := r.readVarU32()
	if err != nil {
		return err
	}
	if count > maxDecodeGlobals {
		return r.errf("global count %d exceeds cap %d", count, maxDecodeGlobals)
	}
	m.globals = make([]globalDef, count)
	for i := uint32(0); i < count; i++ {
		gt, err := r.readGlobalType()
		if err != nil {
			return err
		}
		initExpr, err := r.readConstExpr()
		if err != nil {
			return err
		}
		m.globals[i] = globalDef{typ: gt, init: initExpr}
	}
	return nil
}

func decodeExportSection(r *binReader, m *parsedModule) error {
	count, err := r.readVarU32()
	if err != nil {
		return err
	}
	if count > maxDecodeExports {
		return r.errf("export count %d exceeds cap %d", count, maxDecodeExports)
	}
	m.exports = make([]ExportDesc, count)
	seen := make(map[string]struct{}, count)
	for i := uint32(0); i < count; i++ {
		name, err := r.readName()
		if err != nil {
			return err
		}
		if _, dup := seen[name]; dup {
			return r.errf("duplicate export name %q", name)
		}
		seen[name] = struct{}{}
		kindByte, err := r.readByte()
		if err != nil {
			return err
		}
		if ExternKind(kindByte) > ExternGlobal {
			return r.errf("invalid export kind 0x%02x", kindByte)
		}
		idx, err := r.readVarU32()
		if err != nil {
			return err
		}
		m.exports[i] = ExportDesc{
			Name:  name,
			Kind:  ExternKind(kindByte),
			Index: idx,
		}
	}
	return nil
}

func decodeElementSection(r *binReader, m *parsedModule) error {
	count, err := r.readVarU32()
	if err != nil {
		return err
	}
	if count > maxDecodeElements {
		return r.errf("element segment count %d exceeds cap %d", count, maxDecodeElements)
	}
	m.elements = make([]elemSegment, count)
	for i := uint32(0); i < count; i++ {
		flags, err := r.readVarU32()
		if err != nil {
			return err
		}
		var seg elemSegment
		switch flags {
		case 0: // active table 0, funcidx vec
			seg.tableIdx = 0
			off, err := r.readConstExpr()
			if err != nil {
				return err
			}
			seg.offset = off
		case 1: // passive, elemkind (0x00), funcidx vec
			seg.passive = true
			ek, err := r.readByte()
			if err != nil || ek != 0x00 {
				return r.errf("unsupported passive element kind")
			}
		case 2: // active explicit tableidx, offset, elemkind (0x00), funcidx vec
			tblIdx, err := r.readVarU32()
			if err != nil {
				return err
			}
			seg.tableIdx = tblIdx
			off, err := r.readConstExpr()
			if err != nil {
				return err
			}
			seg.offset = off
			ek, err := r.readByte()
			if err != nil || ek != 0x00 {
				return r.errf("unsupported active element kind")
			}
		default:
			return r.errf("unsupported element segment flags %d", flags)
		}
		nFuncs, err := r.readVarU32()
		if err != nil {
			return err
		}
		if nFuncs > maxDecodeTableElems {
			return r.errf("element func count %d exceeds cap %d", nFuncs, maxDecodeTableElems)
		}
		if nFuncs > 0 {
			seg.funcIdxs = make([]uint32, nFuncs)
			for j := uint32(0); j < nFuncs; j++ {
				fidx, err := r.readVarU32()
				if err != nil {
					return err
				}
				seg.funcIdxs[j] = fidx
			}
		}
		m.elements[i] = seg
	}
	return nil
}

func decodeCodeSection(r *binReader, m *parsedModule) error {
	count, err := r.readVarU32()
	if err != nil {
		return err
	}
	if count > maxDecodeFuncs {
		return r.errf("code count %d exceeds cap %d", count, maxDecodeFuncs)
	}
	m.codes = make([]funcBody, count)
	for i := uint32(0); i < count; i++ {
		bodySize, err := r.readVarU32()
		if err != nil {
			return err
		}
		if bodySize == 0 || bodySize > maxDecodeCodeBytes {
			return r.errf("invalid code body size %d", bodySize)
		}
		if uint64(bodySize) > uint64(r.remaining()) {
			return r.errf("code body size %d exceeds remaining %d bytes", bodySize, r.remaining())
		}
		bodyBytes, err := r.readBytes(int(bodySize))
		if err != nil {
			return err
		}
		br := binReader{buf: bodyBytes, section: SectionCode}
		localDeclCount, err := br.readVarU32()
		if err != nil {
			return err
		}
		if localDeclCount > maxDecodeLocals {
			return br.errf("local decl count %d exceeds cap %d", localDeclCount, maxDecodeLocals)
		}
		var groups []localGroup
		if localDeclCount > 0 {
			groups = make([]localGroup, localDeclCount)
			var total uint64
			for j := uint32(0); j < localDeclCount; j++ {
				n, err := br.readVarU32()
				if err != nil {
					return err
				}
				vt, err := br.readValType()
				if err != nil {
					return err
				}
				total += uint64(n)
				if total > maxDecodeLocals {
					return br.errf("total locals %d exceeds cap %d", total, maxDecodeLocals)
				}
				groups[j] = localGroup{count: n, typ: vt}
			}
		}
		codeSlice := br.buf[br.pos:]
		if len(codeSlice) == 0 {
			return br.errf("empty function bytecode")
		}
		// Copy code bytes only if needed? Keeping a compact copy decouples
		// the compiled module from caller's raw input slice, and Compile discards
		// parsedModule after building flat IR anyway.
		m.codes[i] = funcBody{
			locals: groups,
			code:   codeSlice,
		}
	}
	return nil
}

func decodeDataSection(r *binReader, m *parsedModule) error {
	count, err := r.readVarU32()
	if err != nil {
		return err
	}
	if count > maxDecodeDataSegments {
		return r.errf("data segment count %d exceeds cap %d", count, maxDecodeDataSegments)
	}
	m.data = make([]dataSegment, count)
	for i := uint32(0); i < count; i++ {
		flags, err := r.readVarU32()
		if err != nil {
			return err
		}
		var seg dataSegment
		switch flags {
		case 0: // active memory 0
			seg.memIdx = 0
			off, err := r.readConstExpr()
			if err != nil {
				return err
			}
			seg.offset = off
		case 1: // passive (bulk-memory)
			seg.passive = true
		case 2: // active explicit memory index
			memIdx, err := r.readVarU32()
			if err != nil {
				return err
			}
			seg.memIdx = memIdx
			off, err := r.readConstExpr()
			if err != nil {
				return err
			}
			seg.offset = off
		default:
			return r.errf("unsupported data segment flags %d", flags)
		}
		size, err := r.readVarU32()
		if err != nil {
			return err
		}
		if size > maxDecodeDataBytes || uint64(size) > uint64(r.remaining()) {
			return r.errf("data segment size %d exceeds limit/remaining", size)
		}
		rawBytes, err := r.readBytes(int(size))
		if err != nil {
			return err
		}
		copied := make([]byte, len(rawBytes))
		copy(copied, rawBytes)
		seg.data = copied
		m.data[i] = seg
	}
	return nil
}
