package wasmext

import (
	"encoding/binary"
	"math"
)

// wasmBuilder programmatically constructs valid WebAssembly 1.0 binaries in
// pure Go for deterministic, zero-toolchain CI testing across all platforms.
type wasmBuilder struct {
	types      []FuncType
	imports    []ImportDesc
	funcTypes  []uint32
	tables     []TableType
	memories   []MemoryType
	globals    []builderGlobal
	exports    []ExportDesc
	hasStart   bool
	startIdx   uint32
	elements   []builderElem
	hasDataCnt bool
	codes      []builderCode
	data       []builderData
	custom     []struct {
		name string
		data []byte
	}
}

type builderGlobal struct {
	typ  GlobalType
	init []byte
}

type builderElem struct {
	offset   []byte
	funcIdxs []uint32
}

type builderCode struct {
	locals []localGroup
	body   []byte // excluding trailing 0x0B (appended automatically if omitted)
}

type builderData struct {
	passive bool
	offset  []byte
	bytes   []byte
}

func (b *wasmBuilder) addType(params, results []ValType) uint32 {
	idx := uint32(len(b.types))
	b.types = append(b.types, FuncType{Params: params, Results: results})
	return idx
}

func (b *wasmBuilder) addFuncImport(mod, name string, typeIdx uint32) uint32 {
	idx := uint32(0)
	for _, imp := range b.imports {
		if imp.Kind == ExternFunc {
			idx++
		}
	}
	b.imports = append(b.imports, ImportDesc{
		Module:  mod,
		Name:    name,
		Kind:    ExternFunc,
		TypeIdx: typeIdx,
	})
	return idx
}

func (b *wasmBuilder) addFunc(typeIdx uint32, locals []localGroup, body []byte) uint32 {
	imported := uint32(0)
	for _, imp := range b.imports {
		if imp.Kind == ExternFunc {
			imported++
		}
	}
	idx := imported + uint32(len(b.funcTypes))
	b.funcTypes = append(b.funcTypes, typeIdx)
	b.codes = append(b.codes, builderCode{locals: locals, body: body})
	return idx
}

func (b *wasmBuilder) addMemory(min uint32, hasMax bool, max uint32) {
	b.memories = append(b.memories, MemoryType{Limits: Limits{Min: min, HasMax: hasMax, Max: max}})
}

func (b *wasmBuilder) addTable(min uint32, hasMax bool, max uint32) {
	b.tables = append(b.tables, TableType{ElemType: 0x70, Limits: Limits{Min: min, HasMax: hasMax, Max: max}})
}

func (b *wasmBuilder) addGlobal(vt ValType, mutable bool, initExpr []byte) uint32 {
	idx := uint32(len(b.globals))
	b.globals = append(b.globals, builderGlobal{typ: GlobalType{ValType: vt, Mutable: mutable}, init: initExpr})
	return idx
}

func (b *wasmBuilder) addExport(name string, kind ExternKind, idx uint32) {
	b.exports = append(b.exports, ExportDesc{Name: name, Kind: kind, Index: idx})
}

func (b *wasmBuilder) addElem(offset uint32, funcIdxs ...uint32) {
	var off []byte
	off = append(off, 0x41)
	off = appendVarI32(off, int32(offset))
	off = append(off, 0x0B)
	b.elements = append(b.elements, builderElem{offset: off, funcIdxs: funcIdxs})
}

func (b *wasmBuilder) addActiveData(offset uint32, data []byte) {
	var off []byte
	off = append(off, 0x41)
	off = appendVarI32(off, int32(offset))
	off = append(off, 0x0B)
	b.data = append(b.data, builderData{offset: off, bytes: data})
}

func (b *wasmBuilder) addPassiveData(data []byte) {
	b.hasDataCnt = true
	b.data = append(b.data, builderData{passive: true, bytes: data})
}

func (b *wasmBuilder) build() []byte {
	out := []byte{0x00, 0x61, 0x73, 0x6D, 0x01, 0x00, 0x00, 0x00}

	// Custom sections at start if any.
	for _, c := range b.custom {
		var p []byte
		p = appendName(p, c.name)
		p = append(p, c.data...)
		out = appendSection(out, SectionCustom, p)
	}

	if len(b.types) > 0 {
		var p []byte
		p = appendVarU32(p, uint32(len(b.types)))
		for _, ft := range b.types {
			p = append(p, 0x60)
			p = appendVarU32(p, uint32(len(ft.Params)))
			for _, t := range ft.Params {
				p = append(p, byte(t))
			}
			p = appendVarU32(p, uint32(len(ft.Results)))
			for _, t := range ft.Results {
				p = append(p, byte(t))
			}
		}
		out = appendSection(out, SectionType, p)
	}

	if len(b.imports) > 0 {
		var p []byte
		p = appendVarU32(p, uint32(len(b.imports)))
		for _, imp := range b.imports {
			p = appendName(p, imp.Module)
			p = appendName(p, imp.Name)
			p = append(p, byte(imp.Kind))
			if imp.Kind == ExternFunc {
				p = appendVarU32(p, imp.TypeIdx)
			}
		}
		out = appendSection(out, SectionImport, p)
	}

	if len(b.funcTypes) > 0 {
		var p []byte
		p = appendVarU32(p, uint32(len(b.funcTypes)))
		for _, tidx := range b.funcTypes {
			p = appendVarU32(p, tidx)
		}
		out = appendSection(out, SectionFunction, p)
	}

	if len(b.tables) > 0 {
		var p []byte
		p = appendVarU32(p, uint32(len(b.tables)))
		for _, t := range b.tables {
			p = append(p, t.ElemType)
			p = appendLimits(p, t.Limits)
		}
		out = appendSection(out, SectionTable, p)
	}

	if len(b.memories) > 0 {
		var p []byte
		p = appendVarU32(p, uint32(len(b.memories)))
		for _, m := range b.memories {
			p = appendLimits(p, m.Limits)
		}
		out = appendSection(out, SectionMemory, p)
	}

	if len(b.globals) > 0 {
		var p []byte
		p = appendVarU32(p, uint32(len(b.globals)))
		for _, g := range b.globals {
			p = append(p, byte(g.typ.ValType))
			if g.typ.Mutable {
				p = append(p, 1)
			} else {
				p = append(p, 0)
			}
			p = append(p, g.init...)
		}
		out = appendSection(out, SectionGlobal, p)
	}

	if len(b.exports) > 0 {
		var p []byte
		p = appendVarU32(p, uint32(len(b.exports)))
		for _, e := range b.exports {
			p = appendName(p, e.Name)
			p = append(p, byte(e.Kind))
			p = appendVarU32(p, e.Index)
		}
		out = appendSection(out, SectionExport, p)
	}

	if b.hasStart {
		var p []byte
		p = appendVarU32(p, b.startIdx)
		out = appendSection(out, SectionStart, p)
	}

	if len(b.elements) > 0 {
		var p []byte
		p = appendVarU32(p, uint32(len(b.elements)))
		for _, el := range b.elements {
			p = append(p, 0x00)
			p = append(p, el.offset...)
			p = appendVarU32(p, uint32(len(el.funcIdxs)))
			for _, f := range el.funcIdxs {
				p = appendVarU32(p, f)
			}
		}
		out = appendSection(out, SectionElement, p)
	}

	if b.hasDataCnt {
		var p []byte
		p = appendVarU32(p, uint32(len(b.data)))
		out = appendSection(out, SectionDataCount, p)
	}

	if len(b.codes) > 0 {
		var p []byte
		p = appendVarU32(p, uint32(len(b.codes)))
		for _, c := range b.codes {
			var body []byte
			body = appendVarU32(body, uint32(len(c.locals)))
			for _, lg := range c.locals {
				body = appendVarU32(body, lg.count)
				body = append(body, byte(lg.typ))
			}
			body = append(body, c.body...)
			body = append(body, 0x0B)
			p = appendVarU32(p, uint32(len(body)))
			p = append(p, body...)
		}
		out = appendSection(out, SectionCode, p)
	}

	if len(b.data) > 0 {
		var p []byte
		p = appendVarU32(p, uint32(len(b.data)))
		for _, d := range b.data {
			if d.passive {
				p = append(p, 0x01)
			} else {
				p = append(p, 0x00)
				p = append(p, d.offset...)
			}
			p = appendVarU32(p, uint32(len(d.bytes)))
			p = append(p, d.bytes...)
		}
		out = appendSection(out, SectionData, p)
	}

	return out
}

func appendSection(dst []byte, id SectionID, payload []byte) []byte {
	dst = append(dst, byte(id))
	dst = appendVarU32(dst, uint32(len(payload)))
	return append(dst, payload...)
}

func appendLimits(dst []byte, lim Limits) []byte {
	if lim.HasMax {
		dst = append(dst, 0x01)
		dst = appendVarU32(dst, lim.Min)
		return appendVarU32(dst, lim.Max)
	}
	dst = append(dst, 0x00)
	return appendVarU32(dst, lim.Min)
}

func appendName(dst []byte, s string) []byte {
	dst = appendVarU32(dst, uint32(len(s)))
	return append(dst, s...)
}

func appendVarU32(dst []byte, v uint32) []byte {
	for {
		b := byte(v & 0x7F)
		v >>= 7
		if v != 0 {
			b |= 0x80
		}
		dst = append(dst, b)
		if v == 0 {
			return dst
		}
	}
}

func appendVarI32(dst []byte, v int32) []byte {
	for {
		b := byte(v & 0x7F)
		v >>= 7
		done := (v == 0 && b&0x40 == 0) || (v == -1 && b&0x40 != 0)
		if !done {
			b |= 0x80
		}
		dst = append(dst, b)
		if done {
			return dst
		}
	}
}

func appendVarI64(dst []byte, v int64) []byte {
	for {
		b := byte(v & 0x7F)
		v >>= 7
		done := (v == 0 && b&0x40 == 0) || (v == -1 && b&0x40 != 0)
		if !done {
			b |= 0x80
		}
		dst = append(dst, b)
		if done {
			return dst
		}
	}
}

func appendF32Const(dst []byte, f float32) []byte {
	dst = append(dst, 0x43)
	var b [4]byte
	binary.LittleEndian.PutUint32(b[:], math.Float32bits(f))
	return append(dst, b[:]...)
}

func appendF64Const(dst []byte, f float64) []byte {
	dst = append(dst, 0x44)
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], math.Float64bits(f))
	return append(dst, b[:]...)
}

func appendI32Const(dst []byte, v int32) []byte {
	dst = append(dst, 0x41)
	return appendVarI32(dst, v)
}

func appendI64Const(dst []byte, v int64) []byte {
	dst = append(dst, 0x42)
	return appendVarI64(dst, v)
}

// buildBatchKernelModule builds a pure hand-assembled WASM 1.0 module
// implementing the complete VibeDB Columnar Batch ABI + a scalar i64 helper.
func buildBatchKernelModule() []byte {
	var b wasmBuilder
	b.addMemory(4, true, 16) // 256 KiB scratch memory

	tVoidI32 := b.addType(nil, []ValType{ValI32})
	tI64I64 := b.addType([]ValType{ValI64}, []ValType{ValI64})
	tBatch3 := b.addType([]ValType{ValI32, ValI32, ValI32}, []ValType{ValI32})
	tBatch4 := b.addType([]ValType{ValI32, ValI32, ValI32, ValI32}, []ValType{ValI32})
	tBatch6 := b.addType([]ValType{ValI32, ValI32, ValI32, ValI32, ValI32, ValI32}, []ValType{ValI32})

	// vibedb_scratch_ptr() -> 0
	fPtr := b.addFunc(tVoidI32, nil, appendI32Const(nil, 0))
	b.addExport(ExportScratchPtr, ExternFunc, fPtr)

	// vibedb_scratch_cap() -> 262144
	fCap := b.addFunc(tVoidI32, nil, appendI32Const(nil, 256*1024))
	b.addExport(ExportScratchCap, ExternFunc, fCap)

	// scalar_eval_i64(x) -> x*3 + 7
	var scalar []byte
	scalar = append(scalar, 0x20, 0) // local.get 0
	scalar = appendI64Const(scalar, 3)
	scalar = append(scalar, 0x7E) // i64.mul
	scalar = appendI64Const(scalar, 7)
	scalar = append(scalar, 0x7C) // i64.add
	fScalar := b.addFunc(tI64I64, nil, scalar)
	b.addExport("scalar_eval_i64", ExternFunc, fScalar)

	// vibedb_eval_i64_batch(inPtr=0, count=1, outPtr=2) -> count
	// local 3: inEnd = inPtr + count*8
	// loop:
	//   *outPtr = (*inPtr)*3 + 7
	//   outPtr += 8
	//   inPtr += 8; if inPtr != inEnd goto loop
	var i64Body []byte
	i64Body = append(i64Body, 0x20, 1)                            // local.get count
	i64Body = append(i64Body, 0x45)                               // i32.eqz
	i64Body = append(i64Body, 0x04, 0x40, 0x41, 0x00, 0x0F, 0x0B) // if { return 0 }
	// inEnd = inPtr + (count << 3)
	i64Body = append(i64Body, 0x20, 0)
	i64Body = append(i64Body, 0x20, 1, 0x41, 3, 0x74) // count << 3
	i64Body = append(i64Body, 0x6A, 0x21, 3)          // i32.add; local.set 3 (inEnd)
	// loop
	i64Body = append(i64Body, 0x03, 0x40)
	i64Body = append(i64Body, 0x20, 2)             // local.get outPtr
	i64Body = append(i64Body, 0x20, 0, 0x29, 3, 0) // local.get inPtr; i64.load align=3 off=0
	i64Body = appendI64Const(i64Body, 3)
	i64Body = append(i64Body, 0x7E) // i64.mul
	i64Body = appendI64Const(i64Body, 7)
	i64Body = append(i64Body, 0x7C)       // i64.add
	i64Body = append(i64Body, 0x37, 3, 0) // i64.store align=3 off=0
	// outPtr += 8
	i64Body = append(i64Body, 0x20, 2, 0x41, 8, 0x6A, 0x21, 2)
	// inPtr += 8; if inPtr != inEnd br 0
	i64Body = append(i64Body, 0x20, 0, 0x41, 8, 0x6A, 0x22, 0, 0x20, 3, 0x47, 0x0D, 0)
	i64Body = append(i64Body, 0x0B)    // end loop
	i64Body = append(i64Body, 0x20, 1) // return count
	fI64 := b.addFunc(tBatch3, []localGroup{{count: 1, typ: ValI32}}, i64Body)
	b.addExport(ExportEvalI64Batch, ExternFunc, fI64)

	// vibedb_eval_f64_batch(inPtr=0, count=1, outPtr=2) -> count: y = x*1.5 + 2.25
	var f64Body []byte
	f64Body = append(f64Body, 0x20, 1, 0x45, 0x04, 0x40, 0x41, 0x00, 0x0F, 0x0B)
	f64Body = append(f64Body, 0x20, 0, 0x20, 1, 0x41, 3, 0x74, 0x6A, 0x21, 3)
	f64Body = append(f64Body, 0x03, 0x40)
	f64Body = append(f64Body, 0x20, 2)
	f64Body = append(f64Body, 0x20, 0, 0x2B, 3, 0) // f64.load
	f64Body = appendF64Const(f64Body, 1.5)
	f64Body = append(f64Body, 0xA2) // f64.mul
	f64Body = appendF64Const(f64Body, 2.25)
	f64Body = append(f64Body, 0xA0)       // f64.add
	f64Body = append(f64Body, 0x39, 3, 0) // f64.store
	f64Body = append(f64Body, 0x20, 2, 0x41, 8, 0x6A, 0x21, 2)
	f64Body = append(f64Body, 0x20, 0, 0x41, 8, 0x6A, 0x22, 0, 0x20, 3, 0x47, 0x0D, 0)
	f64Body = append(f64Body, 0x0B, 0x20, 1)
	fF64 := b.addFunc(tBatch3, []localGroup{{count: 1, typ: ValI32}}, f64Body)
	b.addExport(ExportEvalF64Batch, ExternFunc, fF64)

	// vibedb_eval_i64_binary_batch(aPtr=0, bPtr=1, count=2, outPtr=3) -> count: a*a + b
	var binBody []byte
	binBody = append(binBody, 0x20, 2, 0x45, 0x04, 0x40, 0x41, 0x00, 0x0F, 0x0B)
	binBody = append(binBody, 0x20, 0, 0x20, 2, 0x41, 3, 0x74, 0x6A, 0x21, 4) // local 4 = aEnd
	binBody = append(binBody, 0x03, 0x40)
	binBody = append(binBody, 0x20, 3)             // outPtr
	binBody = append(binBody, 0x20, 0, 0x29, 3, 0) // *aPtr
	binBody = append(binBody, 0x22, 5)             // tee local 5 (i64)
	binBody = append(binBody, 0x20, 5, 0x7E)       // a*a
	binBody = append(binBody, 0x20, 1, 0x29, 3, 0) // *bPtr
	binBody = append(binBody, 0x7C)                // + b
	binBody = append(binBody, 0x37, 3, 0)          // store
	binBody = append(binBody, 0x20, 1, 0x41, 8, 0x6A, 0x21, 1)
	binBody = append(binBody, 0x20, 3, 0x41, 8, 0x6A, 0x21, 3)
	binBody = append(binBody, 0x20, 0, 0x41, 8, 0x6A, 0x22, 0, 0x20, 4, 0x47, 0x0D, 0)
	binBody = append(binBody, 0x0B, 0x20, 2)
	fBin := b.addFunc(tBatch4, []localGroup{{count: 1, typ: ValI32}, {count: 1, typ: ValI64}}, binBody)
	b.addExport(ExportEvalI64BinaryBatch, ExternFunc, fBin)

	// vibedb_eval_bytes_batch(dataPtr=0, offsetsPtr=1, count=2, outDataPtr=3, outOffsetsPtr=4, outCap=5) -> totalBytes
	// ASCII uppercase for all rows; preserves lengths identically so offsets copy via memory.copy!
	// local 6 = totalBytes, local 7 = i, local 8 = ch
	var bytesBody []byte
	// totalBytes = load32(offsetsPtr + count*4)
	bytesBody = append(bytesBody, 0x20, 1, 0x20, 2, 0x41, 2, 0x74, 0x6A, 0x28, 2, 0, 0x21, 6)
	// if totalBytes > outCap { return -2 }
	bytesBody = append(bytesBody, 0x20, 6, 0x20, 5, 0x4B) // i32.gt_u
	bytesBody = append(bytesBody, 0x04, 0x40)
	bytesBody = appendI32Const(bytesBody, GuestErrOutputTooSmall)
	bytesBody = append(bytesBody, 0x0F, 0x0B)
	// memory.copy(outOffsetsPtr, offsetsPtr, (count+1)*4)
	bytesBody = append(bytesBody, 0x20, 4, 0x20, 1, 0x20, 2, 0x41, 1, 0x6A, 0x41, 2, 0x74, 0xFC, 10, 0, 0)
	// if totalBytes == 0 { return 0 }
	bytesBody = append(bytesBody, 0x20, 6, 0x45, 0x04, 0x40, 0x41, 0, 0x0F, 0x0B)
	// loop i=0..totalBytes-1: ch = mem[dataPtr+i]; if ch >= 'a' && ch <= 'z' { ch -= 32 }; mem[outDataPtr+i] = ch
	bytesBody = append(bytesBody, 0x03, 0x40)
	bytesBody = append(bytesBody, 0x20, 0, 0x20, 7, 0x6A, 0x2D, 0, 0, 0x21, 8) // ch = mem[dataPtr+i]
	// if (ch - 'a') <= 25 { ch -= 32 }
	bytesBody = append(bytesBody, 0x20, 8)
	bytesBody = appendI32Const(bytesBody, 'a')
	bytesBody = append(bytesBody, 0x6B) // ch - 'a'
	bytesBody = appendI32Const(bytesBody, 25)
	bytesBody = append(bytesBody, 0x4D) // i32.le_u
	bytesBody = append(bytesBody, 0x04, 0x40)
	bytesBody = append(bytesBody, 0x20, 8)
	bytesBody = appendI32Const(bytesBody, -32)
	bytesBody = append(bytesBody, 0x6A, 0x21, 8)
	bytesBody = append(bytesBody, 0x0B)
	// mem[outDataPtr+i] = ch
	bytesBody = append(bytesBody, 0x20, 3, 0x20, 7, 0x6A, 0x20, 8, 0x3A, 0, 0)
	// i += 1; if i != totalBytes br 0
	bytesBody = append(bytesBody, 0x20, 7, 0x41, 1, 0x6A, 0x22, 7, 0x20, 6, 0x47, 0x0D, 0)
	bytesBody = append(bytesBody, 0x0B)
	bytesBody = append(bytesBody, 0x20, 6) // return totalBytes
	fBytes := b.addFunc(tBatch6, []localGroup{{count: 3, typ: ValI32}}, bytesBody)
	b.addExport(ExportEvalBytesBatch, ExternFunc, fBytes)

	return b.build()
}
