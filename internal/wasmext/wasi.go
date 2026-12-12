package wasmext

import (
	"crypto/rand"
	"encoding/binary"
	"time"
)

const wasiModuleName = "wasi_snapshot_preview1"

// WASI Preview 1 errno codes.
const (
	wasiESUCCESS uint64 = 0
	wasiEBADF    uint64 = 8
	wasiEINVAL   uint64 = 28
	wasiEIO      uint64 = 29
	wasiENOSYS   uint64 = 52
	wasiESPIPE   uint64 = 70
)

// WASI clock IDs.
const (
	wasiClockRealtime  uint32 = 0
	wasiClockMonotonic uint32 = 1
)

var (
	sigWasiFdWrite          = FuncType{Params: []ValType{ValI32, ValI32, ValI32, ValI32}, Results: []ValType{ValI32}}
	sigWasiProcExit         = FuncType{Params: []ValType{ValI32}, Results: nil}
	sigWasiClockTimeGet     = FuncType{Params: []ValType{ValI32, ValI64, ValI32}, Results: []ValType{ValI32}}
	sigWasiClockResGet      = FuncType{Params: []ValType{ValI32, ValI32}, Results: []ValType{ValI32}}
	sigWasiRandomGet        = FuncType{Params: []ValType{ValI32, ValI32}, Results: []ValType{ValI32}}
	sigWasiTwoPtrs          = FuncType{Params: []ValType{ValI32, ValI32}, Results: []ValType{ValI32}}
	sigWasiFdPrestatDirName = FuncType{Params: []ValType{ValI32, ValI32, ValI32}, Results: []ValType{ValI32}}
	sigWasiFdClose          = FuncType{Params: []ValType{ValI32}, Results: []ValType{ValI32}}
	sigWasiFdSeek           = FuncType{Params: []ValType{ValI32, ValI64, ValI32, ValI32}, Results: []ValType{ValI32}}
	sigWasiPollOneoff       = FuncType{Params: []ValType{ValI32, ValI32, ValI32, ValI32}, Results: []ValType{ValI32}}
	sigWasiSchedYield       = FuncType{Params: nil, Results: []ValType{ValI32}}
)

func lookupWASIImport(name string) (HostImport, bool) {
	switch name {
	case "fd_write":
		return HostImport{Module: wasiModuleName, Name: name, Type: sigWasiFdWrite, Fn: wasiFdWrite}, true
	case "proc_exit":
		return HostImport{Module: wasiModuleName, Name: name, Type: sigWasiProcExit, Fn: wasiProcExit}, true
	case "clock_time_get":
		return HostImport{Module: wasiModuleName, Name: name, Type: sigWasiClockTimeGet, Fn: wasiClockTimeGet}, true
	case "clock_res_get":
		return HostImport{Module: wasiModuleName, Name: name, Type: sigWasiClockResGet, Fn: wasiClockResGet}, true
	case "random_get":
		return HostImport{Module: wasiModuleName, Name: name, Type: sigWasiRandomGet, Fn: wasiRandomGet}, true
	case "environ_sizes_get":
		return HostImport{Module: wasiModuleName, Name: name, Type: sigWasiTwoPtrs, Fn: wasiZeroTwoU32}, true
	case "environ_get":
		return HostImport{Module: wasiModuleName, Name: name, Type: sigWasiTwoPtrs, Fn: wasiNoopSuccess}, true
	case "args_sizes_get":
		return HostImport{Module: wasiModuleName, Name: name, Type: sigWasiTwoPtrs, Fn: wasiZeroTwoU32}, true
	case "args_get":
		return HostImport{Module: wasiModuleName, Name: name, Type: sigWasiTwoPtrs, Fn: wasiNoopSuccess}, true
	case "fd_prestat_get":
		return HostImport{Module: wasiModuleName, Name: name, Type: sigWasiTwoPtrs, Fn: wasiEBADFFunc}, true
	case "fd_prestat_dir_name":
		return HostImport{Module: wasiModuleName, Name: name, Type: sigWasiFdPrestatDirName, Fn: wasiEBADFFunc}, true
	case "fd_close":
		return HostImport{Module: wasiModuleName, Name: name, Type: sigWasiFdClose, Fn: wasiEBADFFunc}, true
	case "fd_seek":
		return HostImport{Module: wasiModuleName, Name: name, Type: sigWasiFdSeek, Fn: wasiFdSeek}, true
	case "fd_read":
		return HostImport{Module: wasiModuleName, Name: name, Type: sigWasiFdWrite, Fn: wasiFdRead}, true
	case "fd_fdstat_get":
		return HostImport{Module: wasiModuleName, Name: name, Type: sigWasiTwoPtrs, Fn: wasiFdFdstatGet}, true
	case "fd_fdstat_set_flags":
		return HostImport{Module: wasiModuleName, Name: name, Type: sigWasiTwoPtrs, Fn: wasiENOSYSFunc}, true
	case "poll_oneoff":
		return HostImport{Module: wasiModuleName, Name: name, Type: sigWasiPollOneoff, Fn: wasiENOSYSFunc}, true
	case "sched_yield":
		return HostImport{Module: wasiModuleName, Name: name, Type: sigWasiSchedYield, Fn: wasiNoopSuccess}, true
	default:
		return HostImport{}, false
	}
}

func wasiNoopSuccess(_ *Instance, _ []uint64, results []uint64) error {
	results[0] = wasiESUCCESS
	return nil
}

func wasiEBADFFunc(_ *Instance, _ []uint64, results []uint64) error {
	results[0] = wasiEBADF
	return nil
}

func wasiENOSYSFunc(_ *Instance, _ []uint64, results []uint64) error {
	results[0] = wasiENOSYS
	return nil
}

// wasiZeroTwoU32 handles environ_sizes_get and args_sizes_get with 0 allocs.
func wasiZeroTwoU32(inst *Instance, args []uint64, results []uint64) error {
	p0 := uint64(uint32(args[0]))
	p1 := uint64(uint32(args[1]))
	mem := inst.mem
	memLen := uint64(len(mem))
	if p0+4 > memLen || p1+4 > memLen {
		return &TrapError{Code: TrapOutOfBoundsMemory, Message: "wasi sizes ptr out of bounds"}
	}
	binary.LittleEndian.PutUint32(mem[p0:p0+4], 0)
	binary.LittleEndian.PutUint32(mem[p1:p1+4], 0)
	results[0] = wasiESUCCESS
	return nil
}

// wasiFdWrite captures stdout (fd=1) and stderr (fd=2) into the instance's
// bounded pre-allocated log buffer with 0 heap allocations.
func wasiFdWrite(inst *Instance, args []uint64, results []uint64) error {
	fd := uint32(args[0])
	iovsPtr := uint64(uint32(args[1]))
	iovsLen := uint64(uint32(args[2]))
	nwrittenPtr := uint64(uint32(args[3]))

	if fd != 1 && fd != 2 {
		results[0] = wasiEBADF
		return nil
	}

	mem := inst.mem
	memLen := uint64(len(mem))
	if nwrittenPtr+4 > memLen {
		return &TrapError{Code: TrapOutOfBoundsMemory, Message: "wasi fd_write nwritten ptr out of bounds"}
	}
	if iovsLen > 1<<20 || iovsPtr+iovsLen*8 > memLen {
		return &TrapError{Code: TrapOutOfBoundsMemory, Message: "wasi fd_write iovs out of bounds"}
	}

	var total uint32
	for i := uint64(0); i < iovsLen; i++ {
		off := iovsPtr + i*8
		bufPtr := uint64(binary.LittleEndian.Uint32(mem[off : off+4]))
		bufLen := uint64(binary.LittleEndian.Uint32(mem[off+4 : off+8]))
		if bufPtr+bufLen > memLen {
			return &TrapError{Code: TrapOutOfBoundsMemory, Message: "wasi fd_write buffer out of bounds"}
		}
		if bufLen > 0 {
			rem := cap(inst.logBuf) - len(inst.logBuf)
			if rem > 0 {
				copyLen := bufLen
				if copyLen > uint64(rem) {
					copyLen = uint64(rem)
				}
				inst.logBuf = append(inst.logBuf, mem[bufPtr:bufPtr+copyLen]...)
			}
			total += uint32(bufLen)
		}
	}
	binary.LittleEndian.PutUint32(mem[nwrittenPtr:nwrittenPtr+4], total)
	results[0] = wasiESUCCESS
	return nil
}

func wasiFdRead(inst *Instance, args []uint64, results []uint64) error {
	fd := uint32(args[0])
	nreadPtr := uint64(uint32(args[3]))
	if fd != 0 {
		results[0] = wasiEBADF
		return nil
	}
	mem := inst.mem
	if nreadPtr+4 > uint64(len(mem)) {
		return &TrapError{Code: TrapOutOfBoundsMemory, Message: "wasi fd_read nread ptr out of bounds"}
	}
	binary.LittleEndian.PutUint32(mem[nreadPtr:nreadPtr+4], 0)
	results[0] = wasiESUCCESS
	return nil
}

func wasiFdSeek(_ *Instance, args []uint64, results []uint64) error {
	fd := uint32(args[0])
	if fd <= 2 {
		results[0] = wasiESPIPE
		return nil
	}
	results[0] = wasiEBADF
	return nil
}

func wasiFdFdstatGet(inst *Instance, args []uint64, results []uint64) error {
	fd := uint32(args[0])
	statPtr := uint64(uint32(args[1]))
	if fd > 2 {
		results[0] = wasiEBADF
		return nil
	}
	mem := inst.mem
	if statPtr+24 > uint64(len(mem)) {
		return &TrapError{Code: TrapOutOfBoundsMemory, Message: "wasi fd_fdstat_get ptr out of bounds"}
	}
	clear(mem[statPtr : statPtr+24])
	mem[statPtr] = 2 // filetype = character_device
	results[0] = wasiESUCCESS
	return nil
}

func wasiProcExit(inst *Instance, args []uint64, _ []uint64) error {
	code := int32(args[0])
	inst.exitCode = code
	return &TrapError{
		Code:     TrapProcExit,
		ExitCode: code,
	}
}

// wasiClockTimeGet writes nanoseconds to outPtr with 0 heap allocations.
func wasiClockTimeGet(inst *Instance, args []uint64, results []uint64) error {
	clockID := uint32(args[0])
	outPtr := uint64(uint32(args[2]))
	mem := inst.mem
	if outPtr+8 > uint64(len(mem)) {
		return &TrapError{Code: TrapOutOfBoundsMemory, Message: "wasi clock_time_get ptr out of bounds"}
	}
	var ns uint64
	if fn := inst.mod.cfg.ClockNowNanos; fn != nil {
		ns = fn(clockID)
	} else {
		switch clockID {
		case wasiClockRealtime:
			ns = uint64(time.Now().UnixNano())
		case wasiClockMonotonic:
			ns = uint64(time.Since(inst.startTime).Nanoseconds())
		default:
			results[0] = wasiEINVAL
			return nil
		}
	}
	binary.LittleEndian.PutUint64(mem[outPtr:outPtr+8], ns)
	results[0] = wasiESUCCESS
	return nil
}

func wasiClockResGet(inst *Instance, args []uint64, results []uint64) error {
	clockID := uint32(args[0])
	outPtr := uint64(uint32(args[1]))
	if clockID != wasiClockRealtime && clockID != wasiClockMonotonic {
		results[0] = wasiEINVAL
		return nil
	}
	mem := inst.mem
	if outPtr+8 > uint64(len(mem)) {
		return &TrapError{Code: TrapOutOfBoundsMemory, Message: "wasi clock_res_get ptr out of bounds"}
	}
	binary.LittleEndian.PutUint64(mem[outPtr:outPtr+8], 1000)
	results[0] = wasiESUCCESS
	return nil
}

// wasiRandomGet fills guest memory with cryptographically secure random bytes
// (or a fast zero-alloc deterministic SplitMix64 stream when DeterministicSeed != 0).
func wasiRandomGet(inst *Instance, args []uint64, results []uint64) error {
	bufPtr := uint64(uint32(args[0]))
	bufLen := uint64(uint32(args[1]))
	mem := inst.mem
	if bufPtr+bufLen > uint64(len(mem)) {
		return &TrapError{Code: TrapOutOfBoundsMemory, Message: "wasi random_get buffer out of bounds"}
	}
	dst := mem[bufPtr : bufPtr+bufLen]
	if inst.mod.cfg.DeterministicSeed != 0 {
		fillSplitMix64(&inst.rngState, dst)
		results[0] = wasiESUCCESS
		return nil
	}
	if _, err := rand.Read(dst); err != nil {
		results[0] = wasiEIO
		return nil
	}
	results[0] = wasiESUCCESS
	return nil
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
