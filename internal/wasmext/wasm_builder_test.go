//go:build !nowasm

package wasmext

import (
	"encoding/binary"
	"math"
)

// wasmBuilder programmatically emits WebAssembly 2.0 (+128-bit SIMD v128)
// binaries in pure Go for deterministic testing and benchmarking on every platform.
type wasmBuilder struct {
	types     []builderFuncType
	imports   []builderImport
	funcTypes []uint32
	memories  []builderMemory
	exports   []builderExport
	codes     []builderCode
	data      []builderData
}

type builderFuncType struct {
	params  []ValType
	results []ValType
}

type builderImport struct {
	mod     string
	name    string
	typeIdx uint32
}

type builderMemory struct {
	min    uint32
	hasMax bool
	max    uint32
}

type builderExport struct {
	name string
	kind byte // 0=func, 2=memory
	idx  uint32
}

type builderLocalGroup struct {
	count uint32
	typ   ValType
}

type builderCode struct {
	locals []builderLocalGroup
	body   []byte
}

type builderData struct {
	offset uint32
	bytes  []byte
}

func (b *wasmBuilder) addType(params, results []ValType) uint32 {
	idx := uint32(len(b.types))
	b.types = append(b.types, builderFuncType{params: params, results: results})
	return idx
}

func (b *wasmBuilder) addFuncImport(mod, name string, typeIdx uint32) uint32 {
	idx := uint32(len(b.imports))
	b.imports = append(b.imports, builderImport{mod: mod, name: name, typeIdx: typeIdx})
	return idx
}

func (b *wasmBuilder) addFunc(typeIdx uint32, locals []builderLocalGroup, body []byte) uint32 {
	idx := uint32(len(b.imports) + len(b.funcTypes))
	b.funcTypes = append(b.funcTypes, typeIdx)
	b.codes = append(b.codes, builderCode{locals: locals, body: body})
	return idx
}

func (b *wasmBuilder) addMemory(min uint32, hasMax bool, max uint32) {
	b.memories = append(b.memories, builderMemory{min: min, hasMax: hasMax, max: max})
}

func (b *wasmBuilder) addExportFunc(name string, idx uint32) {
	b.exports = append(b.exports, builderExport{name: name, kind: 0x00, idx: idx})
}

func (b *wasmBuilder) addExportMemory(name string, idx uint32) {
	b.exports = append(b.exports, builderExport{name: name, kind: 0x02, idx: idx})
}

func (b *wasmBuilder) addActiveData(offset uint32, raw []byte) {
	b.data = append(b.data, builderData{offset: offset, bytes: raw})
}

func (b *wasmBuilder) build() []byte {
	out := []byte{0x00, 0x61, 0x73, 0x6D, 0x01, 0x00, 0x00, 0x00}

	if len(b.types) > 0 {
		var p []byte
		p = appendVarU32(p, uint32(len(b.types)))
		for _, ft := range b.types {
			p = append(p, 0x60)
			p = appendVarU32(p, uint32(len(ft.params)))
			for _, t := range ft.params {
				p = append(p, byte(t))
			}
			p = appendVarU32(p, uint32(len(ft.results)))
			for _, t := range ft.results {
				p = append(p, byte(t))
			}
		}
		out = appendSec(out, 1, p)
	}

	if len(b.imports) > 0 {
		var p []byte
		p = appendVarU32(p, uint32(len(b.imports)))
		for _, imp := range b.imports {
			p = appendStr(p, imp.mod)
			p = appendStr(p, imp.name)
			p = append(p, 0x00)
			p = appendVarU32(p, imp.typeIdx)
		}
		out = appendSec(out, 2, p)
	}

	if len(b.funcTypes) > 0 {
		var p []byte
		p = appendVarU32(p, uint32(len(b.funcTypes)))
		for _, tidx := range b.funcTypes {
			p = appendVarU32(p, tidx)
		}
		out = appendSec(out, 3, p)
	}

	if len(b.memories) > 0 {
		var p []byte
		p = appendVarU32(p, uint32(len(b.memories)))
		for _, m := range b.memories {
			if m.hasMax {
				p = append(p, 0x01)
				p = appendVarU32(p, m.min)
				p = appendVarU32(p, m.max)
			} else {
				p = append(p, 0x00)
				p = appendVarU32(p, m.min)
			}
		}
		out = appendSec(out, 5, p)
	}

	if len(b.exports) > 0 {
		var p []byte
		p = appendVarU32(p, uint32(len(b.exports)))
		for _, e := range b.exports {
			p = appendStr(p, e.name)
			p = append(p, e.kind)
			p = appendVarU32(p, e.idx)
		}
		out = appendSec(out, 7, p)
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
		out = appendSec(out, 10, p)
	}

	if len(b.data) > 0 {
		var p []byte
		p = appendVarU32(p, uint32(len(b.data)))
		for _, d := range b.data {
			p = append(p, 0x00, 0x41)
			p = appendVarI32(p, int32(d.offset))
			p = append(p, 0x0B)
			p = appendVarU32(p, uint32(len(d.bytes)))
			p = append(p, d.bytes...)
		}
		out = appendSec(out, 11, p)
	}

	return out
}

func appendSec(dst []byte, id byte, payload []byte) []byte {
	dst = append(dst, id)
	dst = appendVarU32(dst, uint32(len(payload)))
	return append(dst, payload...)
}

func appendStr(dst []byte, s string) []byte {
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

func appendI32Const(dst []byte, v int32) []byte {
	dst = append(dst, 0x41)
	return appendVarI32(dst, v)
}

func appendI64Const(dst []byte, v int64) []byte {
	dst = append(dst, 0x42)
	return appendVarI64(dst, v)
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

func appendSIMD(dst []byte, sub uint32) []byte {
	dst = append(dst, 0xFD)
	return appendVarU32(dst, sub)
}

func appendV128Load(dst []byte, offset uint32) []byte {
	dst = appendSIMD(dst, 0) // v128.load
	dst = appendVarU32(dst, 4)
	return appendVarU32(dst, offset)
}

func appendV128Store(dst []byte, offset uint32) []byte {
	dst = appendSIMD(dst, 11) // v128.store
	dst = appendVarU32(dst, 4)
	return appendVarU32(dst, offset)
}

func appendV128ConstZero(dst []byte) []byte {
	dst = appendSIMD(dst, 12) // v128.const
	return append(dst, make([]byte, 16)...)
}

// buildSIMDBatchKernelModule builds a WebAssembly 2.0 + 128-bit SIMD (v128)
// module implementing:
//   - scalar_eval_i64(x) -> x*3 + 7
//   - vibedb_eval_i64_batch:  2x-unrolled i64x2 SIMD (y = x*3 + 7)
//   - vibedb_eval_f64_batch:  2x-unrolled f64x2 SIMD (y = x*1.5 + 2.25)
//   - vibedb_eval_f32_batch:  2x-unrolled f32x4 SIMD (y = x*1.5 + 2.25)
//   - vibedb_eval_f32_dot:    4x-unrolled f32x4 SIMD dot product (16 floats/iter)
//   - vibedb_eval_f32_cosine: f32x4 SIMD cosine similarity
func buildSIMDBatchKernelModule() []byte {
	var b wasmBuilder
	b.addMemory(4, true, 16) // 256 KiB scratch memory
	b.addExportMemory("memory", 0)

	tVoidI32 := b.addType(nil, []ValType{ValI32})
	tI64I64 := b.addType([]ValType{ValI64}, []ValType{ValI64})
	tBatch3 := b.addType([]ValType{ValI32, ValI32, ValI32}, []ValType{ValI32})
	tDot3 := b.addType([]ValType{ValI32, ValI32, ValI32}, []ValType{ValF32})

	b.addExportFunc(ExportScratchPtr, b.addFunc(tVoidI32, nil, appendI32Const(nil, 0)))
	b.addExportFunc(ExportScratchCap, b.addFunc(tVoidI32, nil, appendI32Const(nil, 256*1024)))

	// scalar_eval_i64(x) -> x*3 + 7
	var scalar []byte
	scalar = append(scalar, 0x20, 0)
	scalar = appendI64Const(scalar, 3)
	scalar = append(scalar, 0x7E)
	scalar = appendI64Const(scalar, 7)
	scalar = append(scalar, 0x7C)
	b.addExportFunc("scalar_eval_i64", b.addFunc(tI64I64, nil, scalar))

	// vibedb_eval_i64_batch(inPtr=0, count=1, outPtr=2) -> count using i64x2 SIMD (0xFD)!
	// locals: 3=rem(i32), 4=vScale(v128), 5=vBias(v128)
	var i64Body []byte
	i64Body = appendI64Const(i64Body, 3)
	i64Body = appendSIMD(i64Body, 18) // i64x2.splat
	i64Body = append(i64Body, 0x21, 4)
	i64Body = appendI64Const(i64Body, 7)
	i64Body = appendSIMD(i64Body, 18) // i64x2.splat
	i64Body = append(i64Body, 0x21, 5)
	i64Body = append(i64Body, 0x20, 1, 0x21, 3) // rem = count
	// SIMD 4-row (2 x v128) unrolled loop while rem >= 4:
	i64Body = append(i64Body, 0x02, 0x40, 0x03, 0x40)          // block { loop {
	i64Body = append(i64Body, 0x20, 3, 0x41, 4, 0x48, 0x0D, 1) // if rem < 4 break
	// Vector 0 (offset 0)
	i64Body = append(i64Body, 0x20, 2)
	i64Body = append(i64Body, 0x20, 0)
	i64Body = appendV128Load(i64Body, 0)
	i64Body = append(i64Body, 0x20, 4)
	i64Body = appendSIMD(i64Body, 213) // i64x2.mul
	i64Body = append(i64Body, 0x20, 5)
	i64Body = appendSIMD(i64Body, 206) // i64x2.add
	i64Body = appendV128Store(i64Body, 0)
	// Vector 1 (offset 16)
	i64Body = append(i64Body, 0x20, 2)
	i64Body = append(i64Body, 0x20, 0)
	i64Body = appendV128Load(i64Body, 16)
	i64Body = append(i64Body, 0x20, 4)
	i64Body = appendSIMD(i64Body, 213) // i64x2.mul
	i64Body = append(i64Body, 0x20, 5)
	i64Body = appendSIMD(i64Body, 206) // i64x2.add
	i64Body = appendV128Store(i64Body, 16)
	// Advance inPtr+=32, outPtr+=32, rem-=4
	i64Body = append(i64Body, 0x20, 0, 0x41, 32, 0x6A, 0x21, 0)
	i64Body = append(i64Body, 0x20, 2, 0x41, 32, 0x6A, 0x21, 2)
	i64Body = append(i64Body, 0x20, 3, 0x41, 4, 0x6B, 0x21, 3)
	i64Body = append(i64Body, 0x0C, 0, 0x0B, 0x0B) // br loop; end; end
	// Scalar tail while rem > 0:
	i64Body = append(i64Body, 0x02, 0x40, 0x03, 0x40)
	i64Body = append(i64Body, 0x20, 3, 0x45, 0x0D, 1) // if rem == 0 break
	i64Body = append(i64Body, 0x20, 2, 0x20, 0, 0x29, 3, 0)
	i64Body = appendI64Const(i64Body, 3)
	i64Body = append(i64Body, 0x7E)
	i64Body = appendI64Const(i64Body, 7)
	i64Body = append(i64Body, 0x7C, 0x37, 3, 0)
	i64Body = append(i64Body, 0x20, 0, 0x41, 8, 0x6A, 0x21, 0)
	i64Body = append(i64Body, 0x20, 2, 0x41, 8, 0x6A, 0x21, 2)
	i64Body = append(i64Body, 0x20, 3, 0x41, 1, 0x6B, 0x21, 3)
	i64Body = append(i64Body, 0x0C, 0, 0x0B, 0x0B)
	i64Body = append(i64Body, 0x20, 1) // return count
	b.addExportFunc(ExportEvalI64Batch, b.addFunc(tBatch3, []builderLocalGroup{
		{count: 1, typ: ValI32},
		{count: 2, typ: ValV128},
	}, i64Body))

	// vibedb_eval_f64_batch(inPtr=0, count=1, outPtr=2) -> count using f64x2 SIMD!
	var f64Body []byte
	f64Body = appendF64Const(f64Body, 1.5)
	f64Body = appendSIMD(f64Body, 20) // f64x2.splat
	f64Body = append(f64Body, 0x21, 4)
	f64Body = appendF64Const(f64Body, 2.25)
	f64Body = appendSIMD(f64Body, 20) // f64x2.splat
	f64Body = append(f64Body, 0x21, 5)
	f64Body = append(f64Body, 0x20, 1, 0x21, 3)
	f64Body = append(f64Body, 0x02, 0x40, 0x03, 0x40)
	f64Body = append(f64Body, 0x20, 3, 0x41, 4, 0x48, 0x0D, 1)
	// Vec 0
	f64Body = append(f64Body, 0x20, 2, 0x20, 0)
	f64Body = appendV128Load(f64Body, 0)
	f64Body = append(f64Body, 0x20, 4)
	f64Body = appendSIMD(f64Body, 242) // f64x2.mul
	f64Body = append(f64Body, 0x20, 5)
	f64Body = appendSIMD(f64Body, 240) // f64x2.add
	f64Body = appendV128Store(f64Body, 0)
	// Vec 1
	f64Body = append(f64Body, 0x20, 2, 0x20, 0)
	f64Body = appendV128Load(f64Body, 16)
	f64Body = append(f64Body, 0x20, 4)
	f64Body = appendSIMD(f64Body, 242)
	f64Body = append(f64Body, 0x20, 5)
	f64Body = appendSIMD(f64Body, 240)
	f64Body = appendV128Store(f64Body, 16)
	f64Body = append(f64Body, 0x20, 0, 0x41, 32, 0x6A, 0x21, 0)
	f64Body = append(f64Body, 0x20, 2, 0x41, 32, 0x6A, 0x21, 2)
	f64Body = append(f64Body, 0x20, 3, 0x41, 4, 0x6B, 0x21, 3)
	f64Body = append(f64Body, 0x0C, 0, 0x0B, 0x0B)
	// Scalar tail
	f64Body = append(f64Body, 0x02, 0x40, 0x03, 0x40)
	f64Body = append(f64Body, 0x20, 3, 0x45, 0x0D, 1)
	f64Body = append(f64Body, 0x20, 2, 0x20, 0, 0x2B, 3, 0)
	f64Body = appendF64Const(f64Body, 1.5)
	f64Body = append(f64Body, 0xA2)
	f64Body = appendF64Const(f64Body, 2.25)
	f64Body = append(f64Body, 0xA0, 0x39, 3, 0)
	f64Body = append(f64Body, 0x20, 0, 0x41, 8, 0x6A, 0x21, 0)
	f64Body = append(f64Body, 0x20, 2, 0x41, 8, 0x6A, 0x21, 2)
	f64Body = append(f64Body, 0x20, 3, 0x41, 1, 0x6B, 0x21, 3)
	f64Body = append(f64Body, 0x0C, 0, 0x0B, 0x0B)
	f64Body = append(f64Body, 0x20, 1)
	b.addExportFunc(ExportEvalF64Batch, b.addFunc(tBatch3, []builderLocalGroup{
		{count: 1, typ: ValI32},
		{count: 2, typ: ValV128},
	}, f64Body))

	// vibedb_eval_f32_batch(inPtr=0, count=1, outPtr=2) -> count using 2x-unrolled f32x4 SIMD (8 floats/iter)!
	var f32Body []byte
	f32Body = appendF32Const(f32Body, 1.5)
	f32Body = appendSIMD(f32Body, 19) // f32x4.splat
	f32Body = append(f32Body, 0x21, 4)
	f32Body = appendF32Const(f32Body, 2.25)
	f32Body = appendSIMD(f32Body, 19) // f32x4.splat
	f32Body = append(f32Body, 0x21, 5)
	f32Body = append(f32Body, 0x20, 1, 0x21, 3)
	f32Body = append(f32Body, 0x02, 0x40, 0x03, 0x40)
	f32Body = append(f32Body, 0x20, 3, 0x41, 8, 0x48, 0x0D, 1)
	// Vec 0 (4 floats)
	f32Body = append(f32Body, 0x20, 2, 0x20, 0)
	f32Body = appendV128Load(f32Body, 0)
	f32Body = append(f32Body, 0x20, 4)
	f32Body = appendSIMD(f32Body, 230) // f32x4.mul
	f32Body = append(f32Body, 0x20, 5)
	f32Body = appendSIMD(f32Body, 228) // f32x4.add
	f32Body = appendV128Store(f32Body, 0)
	// Vec 1 (4 floats)
	f32Body = append(f32Body, 0x20, 2, 0x20, 0)
	f32Body = appendV128Load(f32Body, 16)
	f32Body = append(f32Body, 0x20, 4)
	f32Body = appendSIMD(f32Body, 230)
	f32Body = append(f32Body, 0x20, 5)
	f32Body = appendSIMD(f32Body, 228)
	f32Body = appendV128Store(f32Body, 16)
	f32Body = append(f32Body, 0x20, 0, 0x41, 32, 0x6A, 0x21, 0)
	f32Body = append(f32Body, 0x20, 2, 0x41, 32, 0x6A, 0x21, 2)
	f32Body = append(f32Body, 0x20, 3, 0x41, 8, 0x6B, 0x21, 3)
	f32Body = append(f32Body, 0x0C, 0, 0x0B, 0x0B)
	// Scalar tail
	f32Body = append(f32Body, 0x02, 0x40, 0x03, 0x40)
	f32Body = append(f32Body, 0x20, 3, 0x45, 0x0D, 1)
	f32Body = append(f32Body, 0x20, 2, 0x20, 0, 0x2A, 2, 0)
	f32Body = appendF32Const(f32Body, 1.5)
	f32Body = append(f32Body, 0x94)
	f32Body = appendF32Const(f32Body, 2.25)
	f32Body = append(f32Body, 0x92, 0x38, 2, 0)
	f32Body = append(f32Body, 0x20, 0, 0x41, 4, 0x6A, 0x21, 0)
	f32Body = append(f32Body, 0x20, 2, 0x41, 4, 0x6A, 0x21, 2)
	f32Body = append(f32Body, 0x20, 3, 0x41, 1, 0x6B, 0x21, 3)
	f32Body = append(f32Body, 0x0C, 0, 0x0B, 0x0B)
	f32Body = append(f32Body, 0x20, 1)
	b.addExportFunc(ExportEvalF32Batch, b.addFunc(tBatch3, []builderLocalGroup{
		{count: 1, typ: ValI32},
		{count: 2, typ: ValV128},
	}, f32Body))

	// vibedb_eval_f32_dot(aPtr=0, bPtr=1, count=2) -> f32
	// 4x-unrolled 128-bit f32x4 WASM SIMD (16 float32s / 64 bytes per iter)!
	// locals: 3=acc0..6=acc3(v128), 7=sum(f32)
	var dotBody []byte
	for acc := byte(3); acc <= 6; acc++ {
		dotBody = appendV128ConstZero(dotBody)
		dotBody = append(dotBody, 0x21, acc)
	}
	// 16-float unrolled loop
	dotBody = append(dotBody, 0x02, 0x40, 0x03, 0x40)
	dotBody = append(dotBody, 0x20, 2, 0x41, 16, 0x48, 0x0D, 1) // if count < 16 break
	for lane := 0; lane < 4; lane++ {
		off := uint32(lane * 16)
		acc := byte(3 + lane)
		dotBody = append(dotBody, 0x20, acc)
		dotBody = append(dotBody, 0x20, 0)
		dotBody = appendV128Load(dotBody, off)
		dotBody = append(dotBody, 0x20, 1)
		dotBody = appendV128Load(dotBody, off)
		dotBody = appendSIMD(dotBody, 230) // f32x4.mul
		dotBody = appendSIMD(dotBody, 228) // f32x4.add
		dotBody = append(dotBody, 0x21, acc)
	}
	dotBody = append(dotBody, 0x20, 0)
	dotBody = appendI32Const(dotBody, 64)
	dotBody = append(dotBody, 0x6A, 0x21, 0) // aPtr += 64
	dotBody = append(dotBody, 0x20, 1)
	dotBody = appendI32Const(dotBody, 64)
	dotBody = append(dotBody, 0x6A, 0x21, 1)                    // bPtr += 64
	dotBody = append(dotBody, 0x20, 2, 0x41, 16, 0x6B, 0x21, 2) // count -= 16
	dotBody = append(dotBody, 0x0C, 0, 0x0B, 0x0B)
	// Reduce acc0 = (acc0 + acc1) + (acc2 + acc3)
	dotBody = append(dotBody, 0x20, 3, 0x20, 4)
	dotBody = appendSIMD(dotBody, 228)
	dotBody = append(dotBody, 0x20, 5, 0x20, 6)
	dotBody = appendSIMD(dotBody, 228)
	dotBody = appendSIMD(dotBody, 228)
	dotBody = append(dotBody, 0x21, 3)
	// 4-float loop
	dotBody = append(dotBody, 0x02, 0x40, 0x03, 0x40)
	dotBody = append(dotBody, 0x20, 2, 0x41, 4, 0x48, 0x0D, 1)
	dotBody = append(dotBody, 0x20, 3, 0x20, 0)
	dotBody = appendV128Load(dotBody, 0)
	dotBody = append(dotBody, 0x20, 1)
	dotBody = appendV128Load(dotBody, 0)
	dotBody = appendSIMD(dotBody, 230)
	dotBody = appendSIMD(dotBody, 228)
	dotBody = append(dotBody, 0x21, 3)
	dotBody = append(dotBody, 0x20, 0, 0x41, 16, 0x6A, 0x21, 0)
	dotBody = append(dotBody, 0x20, 1, 0x41, 16, 0x6A, 0x21, 1)
	dotBody = append(dotBody, 0x20, 2, 0x41, 4, 0x6B, 0x21, 2)
	dotBody = append(dotBody, 0x0C, 0, 0x0B, 0x0B)
	// Horizontal sum of acc0's 4 f32 lanes
	dotBody = append(dotBody, 0x20, 3)
	dotBody = appendSIMD(dotBody, 31) // f32x4.extract_lane 0
	dotBody = append(dotBody, 0)
	dotBody = append(dotBody, 0x20, 3)
	dotBody = appendSIMD(dotBody, 31) // lane 1
	dotBody = append(dotBody, 1, 0x92)
	dotBody = append(dotBody, 0x20, 3)
	dotBody = appendSIMD(dotBody, 31) // lane 2
	dotBody = append(dotBody, 2)
	dotBody = append(dotBody, 0x20, 3)
	dotBody = appendSIMD(dotBody, 31) // lane 3
	dotBody = append(dotBody, 3, 0x92, 0x92)
	dotBody = append(dotBody, 0x21, 7)
	// Scalar tail
	dotBody = append(dotBody, 0x02, 0x40, 0x03, 0x40)
	dotBody = append(dotBody, 0x20, 2, 0x45, 0x0D, 1)
	dotBody = append(dotBody, 0x20, 7)
	dotBody = append(dotBody, 0x20, 0, 0x2A, 2, 0)
	dotBody = append(dotBody, 0x20, 1, 0x2A, 2, 0)
	dotBody = append(dotBody, 0x94, 0x92, 0x21, 7)
	dotBody = append(dotBody, 0x20, 0, 0x41, 4, 0x6A, 0x21, 0)
	dotBody = append(dotBody, 0x20, 1, 0x41, 4, 0x6A, 0x21, 1)
	dotBody = append(dotBody, 0x20, 2, 0x41, 1, 0x6B, 0x21, 2)
	dotBody = append(dotBody, 0x0C, 0, 0x0B, 0x0B)
	dotBody = append(dotBody, 0x20, 7)
	b.addExportFunc(ExportEvalF32Dot, b.addFunc(tDot3, []builderLocalGroup{
		{count: 4, typ: ValV128},
		{count: 1, typ: ValF32},
	}, dotBody))

	// vibedb_eval_f32_cosine(aPtr=0, bPtr=1, count=2) -> f32 using f32x4 WASM SIMD!
	// locals: 3=vDot, 4=vNA, 5=vNB, 6=va, 7=vb (v128); 8=dot, 9=na, 10=nb, 11=denom (f32)
	var cosBody []byte
	for acc := byte(3); acc <= 5; acc++ {
		cosBody = appendV128ConstZero(cosBody)
		cosBody = append(cosBody, 0x21, acc)
	}
	cosBody = append(cosBody, 0x02, 0x40, 0x03, 0x40)
	cosBody = append(cosBody, 0x20, 2, 0x41, 4, 0x48, 0x0D, 1)
	cosBody = append(cosBody, 0x20, 0)
	cosBody = appendV128Load(cosBody, 0)
	cosBody = append(cosBody, 0x21, 6)
	cosBody = append(cosBody, 0x20, 1)
	cosBody = appendV128Load(cosBody, 0)
	cosBody = append(cosBody, 0x21, 7)
	// vDot += va * vb
	cosBody = append(cosBody, 0x20, 3, 0x20, 6, 0x20, 7)
	cosBody = appendSIMD(cosBody, 230)
	cosBody = appendSIMD(cosBody, 228)
	cosBody = append(cosBody, 0x21, 3)
	// vNA += va * va
	cosBody = append(cosBody, 0x20, 4, 0x20, 6, 0x20, 6)
	cosBody = appendSIMD(cosBody, 230)
	cosBody = appendSIMD(cosBody, 228)
	cosBody = append(cosBody, 0x21, 4)
	// vNB += vb * vb
	cosBody = append(cosBody, 0x20, 5, 0x20, 7, 0x20, 7)
	cosBody = appendSIMD(cosBody, 230)
	cosBody = appendSIMD(cosBody, 228)
	cosBody = append(cosBody, 0x21, 5)
	cosBody = append(cosBody, 0x20, 0, 0x41, 16, 0x6A, 0x21, 0)
	cosBody = append(cosBody, 0x20, 1, 0x41, 16, 0x6A, 0x21, 1)
	cosBody = append(cosBody, 0x20, 2, 0x41, 4, 0x6B, 0x21, 2)
	cosBody = append(cosBody, 0x0C, 0, 0x0B, 0x0B)
	// Horizontal reduce vDot -> local 8, vNA -> local 9, vNB -> local 10
	reduce4 := func(src, dst byte) {
		cosBody = append(cosBody, 0x20, src)
		cosBody = appendSIMD(cosBody, 31)
		cosBody = append(cosBody, 0)
		cosBody = append(cosBody, 0x20, src)
		cosBody = appendSIMD(cosBody, 31)
		cosBody = append(cosBody, 1, 0x92)
		cosBody = append(cosBody, 0x20, src)
		cosBody = appendSIMD(cosBody, 31)
		cosBody = append(cosBody, 2)
		cosBody = append(cosBody, 0x20, src)
		cosBody = appendSIMD(cosBody, 31)
		cosBody = append(cosBody, 3, 0x92, 0x92, 0x21, dst)
	}
	reduce4(3, 8)
	reduce4(4, 9)
	reduce4(5, 10)
	// Scalar tail
	cosBody = append(cosBody, 0x02, 0x40, 0x03, 0x40)
	cosBody = append(cosBody, 0x20, 2, 0x45, 0x0D, 1)
	cosBody = append(cosBody, 0x20, 8, 0x20, 0, 0x2A, 2, 0, 0x20, 1, 0x2A, 2, 0, 0x94, 0x92, 0x21, 8)
	cosBody = append(cosBody, 0x20, 9, 0x20, 0, 0x2A, 2, 0, 0x20, 0, 0x2A, 2, 0, 0x94, 0x92, 0x21, 9)
	cosBody = append(cosBody, 0x20, 10, 0x20, 1, 0x2A, 2, 0, 0x20, 1, 0x2A, 2, 0, 0x94, 0x92, 0x21, 10)
	cosBody = append(cosBody, 0x20, 0, 0x41, 4, 0x6A, 0x21, 0)
	cosBody = append(cosBody, 0x20, 1, 0x41, 4, 0x6A, 0x21, 1)
	cosBody = append(cosBody, 0x20, 2, 0x41, 1, 0x6B, 0x21, 2)
	cosBody = append(cosBody, 0x0C, 0, 0x0B, 0x0B)
	// denom = sqrt(na * nb); if denom == 0 return 0 else return dot / denom
	cosBody = append(cosBody, 0x20, 9, 0x20, 10, 0x94, 0x91, 0x22, 11)
	cosBody = appendF32Const(cosBody, 0)
	cosBody = append(cosBody, 0x5B, 0x04, 0x7D) // if denom == 0 (result f32)
	cosBody = appendF32Const(cosBody, 0)
	cosBody = append(cosBody, 0x05, 0x20, 8, 0x20, 11, 0x95, 0x0B) // else dot / denom
	b.addExportFunc(ExportEvalF32Cosine, b.addFunc(tDot3, []builderLocalGroup{
		{count: 5, typ: ValV128},
		{count: 4, typ: ValF32},
	}, cosBody))

	return b.build()
}
