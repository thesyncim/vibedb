package gateway

import (
	"crypto/sha256"
	"encoding/binary"
	"hash"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibejson/x/byteview"
)

var (
	rf3SQLTypedCallerRequestDomain = []byte("vibedb/rf3-sql-typed-caller-request\x00")
	rf3SQLCallerRequestDomain      = []byte("vibedb/rf3-sql-caller-request\x00")
)

const requestDigestStackBytes = 512

type requestDigestStreamWorkspace struct {
	hasher hash.Hash
	buf    [1024]byte
	digest replication.Digest
}

var requestDigestStreamPool = memlife.NewPool(func() *requestDigestStreamWorkspace { return &requestDigestStreamWorkspace{hasher: sha256.New()} }, nil)

// replicatedSQLTransactionRequestDigest binds a request ID to the exact caller
// input before any catalog pin or SQL lowering. It is intentionally independent
// of routes and catalog generations so an exact retry survives topology change.
// Small requests frame directly onto the stack and hash with sha256.Sum256;
// larger batches stream through a pooled SHA-256 workspace with zero allocs.
func replicatedSQLTransactionRequestDigest(queries []Query) replication.Digest {
	typed := false
	for queryIndex := range queries {
		if len(queries[queryIndex].ParamTypes) != 0 {
			typed = true
			break
		}
	}
	domain := rf3SQLCallerRequestDomain
	if typed {
		domain = rf3SQLTypedCallerRequestDomain
	}
	total := len(domain) + 8
	overflow := false
	for queryIndex := range queries {
		q := &queries[queryIndex]
		if len(q.SQL) > requestDigestStackBytes-total-24 {
			overflow = true
			break
		}
		total += 24 + len(q.SQL)
		for paramIndex := range q.Params {
			pBytes := len(q.Params[paramIndex].Bytes)
			if pBytes > requestDigestStackBytes-total-16 {
				overflow = true
				break
			}
			total += 16 + pBytes
		}
		if overflow {
			break
		}
		if typed {
			if len(q.ParamTypes) > requestDigestStackBytes-total-8 {
				overflow = true
				break
			}
			total += 8 + len(q.ParamTypes)
		}
	}
	if !overflow {
		var stack [requestDigestStackBytes]byte
		n := copy(stack[:], domain)
		binary.LittleEndian.PutUint64(stack[n:n+8], uint64(len(queries)))
		n += 8
		for queryIndex := range queries {
			q := &queries[queryIndex]
			stack[n] = byte(q.Class)
			binary.LittleEndian.PutUint64(stack[n+8:n+16], uint64(len(q.SQL)))
			n += 16
			n += copy(stack[n:], q.SQL)
			binary.LittleEndian.PutUint64(stack[n:n+8], uint64(len(q.Params)))
			n += 8
			for paramIndex := range q.Params {
				p := &q.Params[paramIndex]
				stack[n] = byte(p.Kind)
				if p.Bool {
					stack[n+1] = 1
				}
				binary.LittleEndian.PutUint64(stack[n+8:n+16], uint64(len(p.Bytes)))
				n += 16
				n += copy(stack[n:], p.Bytes)
			}
			if typed {
				binary.LittleEndian.PutUint64(stack[n:n+8], uint64(len(q.ParamTypes)))
				n += 8
				for _, parameterType := range q.ParamTypes {
					stack[n] = byte(parameterType)
					n++
				}
			}
		}
		return replication.Digest(sha256.Sum256(stack[:n]))
	}
	return replicatedSQLTransactionRequestDigestStream(queries, domain, typed)
}

func replicatedSQLTransactionRequestDigestStream(
	queries []Query,
	domain []byte,
	typed bool,
) replication.Digest {
	ws := requestDigestStreamPool.Get()
	h := ws.hasher
	h.Reset()
	n := 0
	flush := func() {
		if n > 0 {
			_, _ = h.Write(ws.buf[:n])
			n = 0
		}
	}
	writeBytes := func(p []byte) {
		if len(p) == 0 {
			return
		}
		if len(p) <= len(ws.buf)-n {
			n += copy(ws.buf[n:], p)
			return
		}
		flush()
		if len(p) >= len(ws.buf) {
			_, _ = h.Write(p)
			return
		}
		n = copy(ws.buf[:], p)
	}
	writeU64 := func(v uint64) {
		if len(ws.buf)-n < 8 {
			flush()
		}
		binary.LittleEndian.PutUint64(ws.buf[n:n+8], v)
		n += 8
	}
	writeHeader16 := func(b0, b1 byte, v uint64) {
		if len(ws.buf)-n < 16 {
			flush()
		}
		ws.buf[n] = b0
		ws.buf[n+1] = b1
		clear(ws.buf[n+2 : n+8])
		binary.LittleEndian.PutUint64(ws.buf[n+8:n+16], v)
		n += 16
	}
	writeBytes(domain)
	writeU64(uint64(len(queries)))
	for queryIndex := range queries {
		q := &queries[queryIndex]
		writeHeader16(byte(q.Class), 0, uint64(len(q.SQL)))
		writeBytes(byteview.Bytes(q.SQL))
		writeU64(uint64(len(q.Params)))
		for paramIndex := range q.Params {
			p := &q.Params[paramIndex]
			var b1 byte
			if p.Bool {
				b1 = 1
			}
			writeHeader16(byte(p.Kind), b1, uint64(len(p.Bytes)))
			writeBytes(p.Bytes)
		}
		if typed {
			writeU64(uint64(len(q.ParamTypes)))
			for _, parameterType := range q.ParamTypes {
				if n == len(ws.buf) {
					flush()
				}
				ws.buf[n] = byte(parameterType)
				n++
			}
		}
	}
	flush()
	h.Sum(ws.digest[:0])
	digest := ws.digest
	h.Reset()
	requestDigestStreamPool.Put(ws)
	return digest
}
