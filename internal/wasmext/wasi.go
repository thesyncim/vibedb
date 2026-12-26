//go:build !nowasm

package wasmext

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
)

const wasiModuleName = "wasi_snapshot_preview1"

// WASI Preview 1 errno constants.
const (
	wasiESUCCESS uint64 = 0
	wasiEBADF    uint64 = 8
	wasiEINVAL   uint64 = 28
	wasiEIO      uint64 = 29
	wasiENOSYS   uint64 = 52
	wasiESPIPE   uint64 = 70
)

const (
	wasiClockRealtime  uint32 = 0
	wasiClockMonotonic uint32 = 1
)

// wasiInstanceState holds bounded per-instance diagnostic and RNG state so
// sandboxed WASI calls execute with 0 B/op, 0 allocs/op.
type wasiInstanceState struct {
	logBuf    []byte
	startTime time.Time
	rngState  uint64
}

type wasiRegistry struct {
	cfg    Config
	mu     sync.Mutex
	states map[api.Module]*wasiInstanceState
	snap   atomic.Pointer[map[api.Module]*wasiInstanceState]
}

func newWASIRegistry(cfg Config) *wasiRegistry {
	return &wasiRegistry{
		cfg:    cfg,
		states: make(map[api.Module]*wasiInstanceState),
	}
}

func (w *wasiRegistry) publishLocked() {
	if len(w.states) == 0 {
		w.snap.Store(nil)
		return
	}
	cp := make(map[api.Module]*wasiInstanceState, len(w.states))
	for k, v := range w.states {
		cp[k] = v
	}
	w.snap.Store(&cp)
}

func (w *wasiRegistry) attach(mod api.Module, st *wasiInstanceState) {
	w.mu.Lock()
	w.states[mod] = st
	w.publishLocked()
	w.mu.Unlock()
}

func (w *wasiRegistry) detach(mod api.Module) {
	w.mu.Lock()
	delete(w.states, mod)
	w.publishLocked()
	w.mu.Unlock()
}

func (w *wasiRegistry) clear() {
	w.mu.Lock()
	clear(w.states)
	w.snap.Store(nil)
	w.mu.Unlock()
}

func (w *wasiRegistry) lookup(mod api.Module) *wasiInstanceState {
	snap := w.snap.Load()
	if snap == nil {
		return nil
	}
	return (*snap)[mod]
}

// registerSandboxedWASI registers a minimal, zero-alloc, zero-filesystem-escape
// wasi_snapshot_preview1 host module on rt.
func (w *wasiRegistry) register(ctx context.Context, rt wazero.Runtime) error {
	b := rt.NewHostModuleBuilder(wasiModuleName)

	i32 := api.ValueTypeI32
	i64 := api.ValueTypeI64

	noopSuccess := api.GoModuleFunc(func(_ context.Context, _ api.Module, stack []uint64) {
		stack[0] = wasiESUCCESS
	})
	ebadf := api.GoModuleFunc(func(_ context.Context, _ api.Module, stack []uint64) {
		stack[0] = wasiEBADF
	})
	enosys := api.GoModuleFunc(func(_ context.Context, _ api.Module, stack []uint64) {
		stack[0] = wasiENOSYS
	})
	zeroTwoU32 := api.GoModuleFunc(func(_ context.Context, mod api.Module, stack []uint64) {
		mem := mod.Memory()
		if mem == nil || !mem.WriteUint32Le(uint32(stack[0]), 0) || !mem.WriteUint32Le(uint32(stack[1]), 0) {
			stack[0] = wasiEINVAL
			return
		}
		stack[0] = wasiESUCCESS
	})

	b.NewFunctionBuilder().
		WithGoModuleFunction(api.GoModuleFunc(w.fdWrite), []api.ValueType{i32, i32, i32, i32}, []api.ValueType{i32}).
		Export("fd_write")
	b.NewFunctionBuilder().
		WithGoModuleFunction(api.GoModuleFunc(w.fdRead), []api.ValueType{i32, i32, i32, i32}, []api.ValueType{i32}).
		Export("fd_read")
	b.NewFunctionBuilder().
		WithGoModuleFunction(api.GoModuleFunc(w.fdSeek), []api.ValueType{i32, i64, i32, i32}, []api.ValueType{i32}).
		Export("fd_seek")
	b.NewFunctionBuilder().
		WithGoModuleFunction(api.GoModuleFunc(w.fdFdstatGet), []api.ValueType{i32, i32}, []api.ValueType{i32}).
		Export("fd_fdstat_get")
	b.NewFunctionBuilder().
		WithGoModuleFunction(enosys, []api.ValueType{i32, i32}, []api.ValueType{i32}).
		Export("fd_fdstat_set_flags")
	b.NewFunctionBuilder().
		WithGoModuleFunction(ebadf, []api.ValueType{i32}, []api.ValueType{i32}).
		Export("fd_close")
	b.NewFunctionBuilder().
		WithGoModuleFunction(ebadf, []api.ValueType{i32, i32}, []api.ValueType{i32}).
		Export("fd_prestat_get")
	b.NewFunctionBuilder().
		WithGoModuleFunction(ebadf, []api.ValueType{i32, i32, i32}, []api.ValueType{i32}).
		Export("fd_prestat_dir_name")
	b.NewFunctionBuilder().
		WithGoModuleFunction(api.GoModuleFunc(w.procExit), []api.ValueType{i32}, nil).
		Export("proc_exit")
	b.NewFunctionBuilder().
		WithGoModuleFunction(api.GoModuleFunc(w.clockTimeGet), []api.ValueType{i32, i64, i32}, []api.ValueType{i32}).
		Export("clock_time_get")
	b.NewFunctionBuilder().
		WithGoModuleFunction(api.GoModuleFunc(w.clockResGet), []api.ValueType{i32, i32}, []api.ValueType{i32}).
		Export("clock_res_get")
	b.NewFunctionBuilder().
		WithGoModuleFunction(api.GoModuleFunc(w.randomGet), []api.ValueType{i32, i32}, []api.ValueType{i32}).
		Export("random_get")
	b.NewFunctionBuilder().
		WithGoModuleFunction(zeroTwoU32, []api.ValueType{i32, i32}, []api.ValueType{i32}).
		Export("environ_sizes_get")
	b.NewFunctionBuilder().
		WithGoModuleFunction(noopSuccess, []api.ValueType{i32, i32}, []api.ValueType{i32}).
		Export("environ_get")
	b.NewFunctionBuilder().
		WithGoModuleFunction(zeroTwoU32, []api.ValueType{i32, i32}, []api.ValueType{i32}).
		Export("args_sizes_get")
	b.NewFunctionBuilder().
		WithGoModuleFunction(noopSuccess, []api.ValueType{i32, i32}, []api.ValueType{i32}).
		Export("args_get")
	b.NewFunctionBuilder().
		WithGoModuleFunction(enosys, []api.ValueType{i32, i32, i32, i32}, []api.ValueType{i32}).
		Export("poll_oneoff")
	b.NewFunctionBuilder().
		WithGoModuleFunction(noopSuccess, nil, []api.ValueType{i32}).
		Export("sched_yield")

	_, err := b.Instantiate(ctx)
	return err
}

func (w *wasiRegistry) fdWrite(_ context.Context, mod api.Module, stack []uint64) {
	fd := uint32(stack[0])
	iovsPtr := uint32(stack[1])
	iovsLen := uint32(stack[2])
	nwrittenPtr := uint32(stack[3])

	if fd != 1 && fd != 2 {
		stack[0] = wasiEBADF
		return
	}
	mem := mod.Memory()
	if mem == nil {
		stack[0] = wasiEINVAL
		return
	}
	if uint64(iovsLen) > 1<<20 {
		stack[0] = wasiEINVAL
		return
	}
	iovBytes, ok := mem.Read(iovsPtr, iovsLen*8)
	if !ok {
		stack[0] = wasiEINVAL
		return
	}

	st := w.lookup(mod)
	var total uint32
	for i := uint32(0); i < iovsLen; i++ {
		off := i * 8
		bufPtr := binary.LittleEndian.Uint32(iovBytes[off : off+4])
		bufLen := binary.LittleEndian.Uint32(iovBytes[off+4 : off+8])
		if bufLen == 0 {
			continue
		}
		chunk, ok := mem.Read(bufPtr, bufLen)
		if !ok {
			stack[0] = wasiEINVAL
			return
		}
		if st != nil {
			rem := cap(st.logBuf) - len(st.logBuf)
			if rem > 0 {
				copyLen := int(bufLen)
				if copyLen > rem {
					copyLen = rem
				}
				st.logBuf = append(st.logBuf, chunk[:copyLen]...)
			}
		}
		total += bufLen
	}
	if !mem.WriteUint32Le(nwrittenPtr, total) {
		stack[0] = wasiEINVAL
		return
	}
	stack[0] = wasiESUCCESS
}

func (w *wasiRegistry) fdRead(_ context.Context, mod api.Module, stack []uint64) {
	fd := uint32(stack[0])
	nreadPtr := uint32(stack[3])
	if fd != 0 {
		stack[0] = wasiEBADF
		return
	}
	mem := mod.Memory()
	if mem == nil || !mem.WriteUint32Le(nreadPtr, 0) {
		stack[0] = wasiEINVAL
		return
	}
	stack[0] = wasiESUCCESS
}

func (w *wasiRegistry) fdSeek(_ context.Context, _ api.Module, stack []uint64) {
	if uint32(stack[0]) <= 2 {
		stack[0] = wasiESPIPE
		return
	}
	stack[0] = wasiEBADF
}

func (w *wasiRegistry) fdFdstatGet(_ context.Context, mod api.Module, stack []uint64) {
	fd := uint32(stack[0])
	statPtr := uint32(stack[1])
	if fd > 2 {
		stack[0] = wasiEBADF
		return
	}
	mem := mod.Memory()
	if mem == nil {
		stack[0] = wasiEINVAL
		return
	}
	buf, ok := mem.Read(statPtr, 24)
	if !ok {
		stack[0] = wasiEINVAL
		return
	}
	clear(buf)
	buf[0] = 2 // filetype = character_device
	stack[0] = wasiESUCCESS
}

func (w *wasiRegistry) procExit(ctx context.Context, mod api.Module, stack []uint64) {
	_ = mod.CloseWithExitCode(ctx, uint32(stack[0]))
}

func (w *wasiRegistry) clockTimeGet(_ context.Context, mod api.Module, stack []uint64) {
	clockID := uint32(stack[0])
	outPtr := uint32(stack[2])
	mem := mod.Memory()
	if mem == nil {
		stack[0] = wasiEINVAL
		return
	}
	var ns uint64
	if w.cfg.ClockNowNanos != nil {
		ns = w.cfg.ClockNowNanos(clockID)
	} else {
		switch clockID {
		case wasiClockRealtime:
			ns = uint64(time.Now().UnixNano())
		case wasiClockMonotonic:
			if st := w.lookup(mod); st != nil {
				ns = uint64(time.Since(st.startTime).Nanoseconds())
			} else {
				ns = uint64(time.Now().UnixNano())
			}
		default:
			stack[0] = wasiEINVAL
			return
		}
	}
	if !mem.WriteUint64Le(outPtr, ns) {
		stack[0] = wasiEINVAL
		return
	}
	stack[0] = wasiESUCCESS
}

func (w *wasiRegistry) clockResGet(_ context.Context, mod api.Module, stack []uint64) {
	clockID := uint32(stack[0])
	outPtr := uint32(stack[1])
	if clockID != wasiClockRealtime && clockID != wasiClockMonotonic {
		stack[0] = wasiEINVAL
		return
	}
	mem := mod.Memory()
	if mem == nil || !mem.WriteUint64Le(outPtr, 1000) {
		stack[0] = wasiEINVAL
		return
	}
	stack[0] = wasiESUCCESS
}

func (w *wasiRegistry) randomGet(_ context.Context, mod api.Module, stack []uint64) {
	bufPtr := uint32(stack[0])
	bufLen := uint32(stack[1])
	mem := mod.Memory()
	if mem == nil {
		stack[0] = wasiEINVAL
		return
	}
	dst, ok := mem.Read(bufPtr, bufLen)
	if !ok {
		stack[0] = wasiEINVAL
		return
	}
	if w.cfg.DeterministicSeed != 0 {
		if st := w.lookup(mod); st != nil {
			fillSplitMix64(&st.rngState, dst)
			stack[0] = wasiESUCCESS
			return
		}
	}
	if _, err := rand.Read(dst); err != nil {
		stack[0] = wasiEIO
		return
	}
	stack[0] = wasiESUCCESS
}

func fillSplitMix64(state *uint64, dst []byte) {
	i := 0
	for i+8 <= len(dst) {
		*state += 0x9e3779b97f4a7c15
		z := *state
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		z = z ^ (z >> 31)
		binary.LittleEndian.PutUint64(dst[i:i+8], z)
		i += 8
	}
	if i < len(dst) {
		*state += 0x9e3779b97f4a7c15
		z := *state
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		z = z ^ (z >> 31)
		for i < len(dst) {
			dst[i] = byte(z)
			z >>= 8
			i++
		}
	}
}
