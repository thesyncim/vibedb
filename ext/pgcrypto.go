package ext

import (
	"crypto/md5"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/binary"
	"hash"
	"strconv"
	"sync"
)

const (
	pgcryptoMaxRandomBytes = 1024

	// Default cost / round counts matching PostgreSQL pgcrypto conventions.
	bfDefaultCost       = 6
	bfMinCost           = 4
	bfMaxCost           = 31
	sha256DefaultRounds = 5000
	sha256MinRounds     = 1000
	sha256MaxRounds     = 999999999

	// Standard bcrypt and crypt(3) base64 alphabets.
	bcryptB64 = "./ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"
	cryptB64  = "./0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
)

type hmacAlg uint8

const (
	algUnknown hmacAlg = iota
	algMD5
	algSHA1
	algSHA256
	algSHA384
	algSHA512
)

func parseHashAlg(b []byte) hmacAlg {
	switch {
	case equalFoldASCIIBytes(b, "sha256"):
		return algSHA256
	case equalFoldASCIIBytes(b, "sha512"):
		return algSHA512
	case equalFoldASCIIBytes(b, "sha384"):
		return algSHA384
	case equalFoldASCIIBytes(b, "sha1"):
		return algSHA1
	case equalFoldASCIIBytes(b, "md5"):
		return algMD5
	default:
		return algUnknown
	}
}

func equalFoldASCIIBytes(b []byte, lower string) bool {
	if len(b) != len(lower) {
		return false
	}
	for i := 0; i < len(lower); i++ {
		c := b[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != lower[i] {
			return false
		}
	}
	return true
}

// hmacScratch keeps the hash.Hash instance and RFC 2104 pad/digest arrays on a
// single pooled struct so passing slices to the hash.Hash interface never
// causes stack escapes or per-call heap allocations.
type hmacScratch struct {
	h      hash.Hash
	kBlock [128]byte
	ipad   [128]byte
	opad   [128]byte
	inner  [64]byte
	outer  [64]byte
	// Extra scratch for zero-alloc RFC 2898 PBKDF2-HMAC-SHA256.
	saltBuf [128]byte
	u       [32]byte
	t       [32]byte
}

var (
	hmacMD5Pool    = sync.Pool{New: func() any { return &hmacScratch{h: md5.New()} }}
	hmacSHA1Pool   = sync.Pool{New: func() any { return &hmacScratch{h: sha1.New()} }}
	hmacSHA256Pool = sync.Pool{New: func() any { return &hmacScratch{h: sha256.New()} }}
	hmacSHA384Pool = sync.Pool{New: func() any { return &hmacScratch{h: sha512.New384()} }}
	hmacSHA512Pool = sync.Pool{New: func() any { return &hmacScratch{h: sha512.New()} }}
)

// AppendDigest appends the raw cryptographic digest of data for alg
// ("md5", "sha1", "sha256", "sha384", "sha512") into dst with 0 B/op, 0 allocs/op.
func AppendDigest(dst, data, alg []byte) ([]byte, error) {
	switch parseHashAlg(alg) {
	case algMD5:
		sum := md5.Sum(data)
		return append(dst, sum[:]...), nil
	case algSHA1:
		sum := sha1.Sum(data)
		return append(dst, sum[:]...), nil
	case algSHA256:
		sum := sha256.Sum256(data)
		return append(dst, sum[:]...), nil
	case algSHA384:
		sum := sha512.Sum384(data)
		return append(dst, sum[:]...), nil
	case algSHA512:
		sum := sha512.Sum512(data)
		return append(dst, sum[:]...), nil
	default:
		return dst, errInvalidArg("cannot use digest algorithm: unsupported hash type")
	}
}

// AppendHMAC appends the RFC 2104 HMAC of data under key for alg into dst
// with 0 B/op, 0 allocs/op.
func AppendHMAC(dst, data, key, alg []byte) ([]byte, error) {
	var (
		pool      *sync.Pool
		blockSize int
		digestLen int
	)
	switch parseHashAlg(alg) {
	case algMD5:
		pool, blockSize, digestLen = &hmacMD5Pool, md5.BlockSize, md5.Size
	case algSHA1:
		pool, blockSize, digestLen = &hmacSHA1Pool, sha1.BlockSize, sha1.Size
	case algSHA256:
		pool, blockSize, digestLen = &hmacSHA256Pool, sha256.BlockSize, sha256.Size
	case algSHA384:
		pool, blockSize, digestLen = &hmacSHA384Pool, sha512.BlockSize, sha512.Size384
	case algSHA512:
		pool, blockSize, digestLen = &hmacSHA512Pool, sha512.BlockSize, sha512.Size
	default:
		return dst, errInvalidArg("cannot use hmac algorithm: unsupported hash type")
	}

	s := pool.Get().(*hmacScratch)
	s.computeHMAC(data, key, blockSize, digestLen)
	dst = append(dst, s.outer[:digestLen]...)
	// Scrub key material from pooled scratch before returning.
	clear(s.kBlock[:blockSize])
	clear(s.ipad[:blockSize])
	clear(s.opad[:blockSize])
	pool.Put(s)
	return dst, nil
}

func (s *hmacScratch) prepareKey(key []byte, blockSize, digestLen int) {
	clear(s.kBlock[:blockSize])
	if len(key) > blockSize {
		s.h.Reset()
		_, _ = s.h.Write(key)
		s.h.Sum(s.kBlock[:0])
	} else {
		copy(s.kBlock[:], key)
	}
	for i := 0; i < blockSize; i++ {
		s.ipad[i] = s.kBlock[i] ^ 0x36
		s.opad[i] = s.kBlock[i] ^ 0x5c
	}
}

func (s *hmacScratch) computeHMACWithPreparedKey(data []byte, blockSize, digestLen int) {
	s.h.Reset()
	_, _ = s.h.Write(s.ipad[:blockSize])
	_, _ = s.h.Write(data)
	s.h.Sum(s.inner[:0])

	s.h.Reset()
	_, _ = s.h.Write(s.opad[:blockSize])
	_, _ = s.h.Write(s.inner[:digestLen])
	s.h.Sum(s.outer[:0])
}

func (s *hmacScratch) computeHMAC(data, key []byte, blockSize, digestLen int) {
	s.prepareKey(key, blockSize, digestLen)
	s.computeHMACWithPreparedKey(data, blockSize, digestLen)
}

// PBKDF2HMACSHA256 derives a key of len(out) <= 32 bytes using RFC 2898
// PBKDF2-HMAC-SHA256 with 0 B/op, 0 allocs/op.
func PBKDF2HMACSHA256(out, password, salt []byte, iterations int) error {
	if iterations < 1 {
		return errInvalidArg("pbkdf2 iteration count must be >= 1")
	}
	if len(out) == 0 || len(out) > sha256.Size {
		return errInvalidArg("pbkdf2 key length must be between 1 and 32 bytes")
	}
	if len(salt)+4 > len((*hmacScratch)(nil).saltBuf) {
		return errInvalidArg("pbkdf2 salt exceeds maximum supported length")
	}
	s := hmacSHA256Pool.Get().(*hmacScratch)
	s.prepareKey(password, sha256.BlockSize, sha256.Size)

	n := copy(s.saltBuf[:], salt)
	binary.BigEndian.PutUint32(s.saltBuf[n:n+4], 1)

	// U_1 = PRF(password, salt || INT_32_BE(1))
	s.computeHMACWithPreparedKey(s.saltBuf[:n+4], sha256.BlockSize, sha256.Size)
	copy(s.u[:], s.outer[:sha256.Size])
	copy(s.t[:], s.outer[:sha256.Size])

	// U_c = PRF(password, U_{c-1}), T ^= U_c
	for iter := 1; iter < iterations; iter++ {
		s.computeHMACWithPreparedKey(s.u[:], sha256.BlockSize, sha256.Size)
		copy(s.u[:], s.outer[:sha256.Size])
		for j := 0; j < sha256.Size; j++ {
			s.t[j] ^= s.u[j]
		}
	}
	copy(out, s.t[:len(out)])

	// Scrub key/password-derived scratch before returning to pool.
	clear(s.kBlock[:sha256.BlockSize])
	clear(s.ipad[:sha256.BlockSize])
	clear(s.opad[:sha256.BlockSize])
	clear(s.u[:])
	clear(s.t[:])
	hmacSHA256Pool.Put(s)
	return nil
}

// encodeCustomBase64 encodes src bytes using the 64-byte alphabet into dst
// without padding, matching bcrypt / crypt(3) base64 lengths.
func encodeCustomBase64(dst, src []byte, alphabet string) []byte {
	i := 0
	for ; i+3 <= len(src); i += 3 {
		v := uint32(src[i])<<16 | uint32(src[i+1])<<8 | uint32(src[i+2])
		dst = append(dst,
			alphabet[(v>>18)&0x3f],
			alphabet[(v>>12)&0x3f],
			alphabet[(v>>6)&0x3f],
			alphabet[v&0x3f],
		)
	}
	rem := len(src) - i
	if rem == 1 {
		v := uint32(src[i]) << 4
		dst = append(dst,
			alphabet[(v>>6)&0x3f],
			alphabet[v&0x3f],
		)
	} else if rem == 2 {
		v := uint32(src[i])<<10 | uint32(src[i+1])<<2
		dst = append(dst,
			alphabet[(v>>12)&0x3f],
			alphabet[(v>>6)&0x3f],
			alphabet[v&0x3f],
		)
	}
	return dst
}

// AppendGenSalt generates a crypt-compatible salt for 'bf' or 'sha256'
// directly into dst with 0 B/op, 0 allocs/op.
func AppendGenSalt(dst, alg []byte, hasIter bool, iter int64) ([]byte, error) {
	switch {
	case equalFoldASCIIBytes(alg, "bf"):
		cost := int64(bfDefaultCost)
		if hasIter {
			cost = iter
		}
		if cost < bfMinCost || cost > bfMaxCost {
			return dst, errInvalidArg("invalid bcrypt cost factor (must be between 4 and 31)")
		}
		var rnd [16]byte
		fillRandomBytes(rnd[:])
		dst = append(dst, '$', '2', 'a', '$', byte('0'+cost/10), byte('0'+cost%10), '$')
		return encodeCustomBase64(dst, rnd[:], bcryptB64), nil

	case equalFoldASCIIBytes(alg, "sha256"), equalFoldASCIIBytes(alg, "sha256crypt"):
		rounds := int64(sha256DefaultRounds)
		if hasIter {
			rounds = iter
		}
		if rounds < sha256MinRounds || rounds > sha256MaxRounds {
			return dst, errInvalidArg("invalid sha256 crypt rounds (must be between 1000 and 999999999)")
		}
		var rnd [12]byte
		fillRandomBytes(rnd[:])
		dst = append(dst, '$', '5', '$', 'r', 'o', 'u', 'n', 'd', 's', '=')
		dst = strconv.AppendInt(dst, rounds, 10)
		dst = append(dst, '$')
		return encodeCustomBase64(dst, rnd[:], cryptB64), nil

	default:
		return dst, errInvalidArg("unsupported gen_salt algorithm (expected 'bf' or 'sha256')")
	}
}

// AppendCrypt computes a deterministic password hash from password and salt
// (produced by gen_salt('bf') or gen_salt('sha256'), or a previously generated
// crypt hash string) directly into dst with 0 B/op, 0 allocs/op.
func AppendCrypt(dst, password, salt []byte) ([]byte, error) {
	// Format 1: $2a$CC$<22-char-salt>[<31-char-hash>] (also accepts $2b$).
	if len(salt) >= 29 && salt[0] == '$' && salt[1] == '2' && (salt[2] == 'a' || salt[2] == 'b') && salt[3] == '$' && salt[6] == '$' {
		d1, d2 := salt[4], salt[5]
		if d1 < '0' || d1 > '9' || d2 < '0' || d2 > '9' {
			return dst, errInvalidArg("invalid bcrypt salt cost")
		}
		cost := int(d1-'0')*10 + int(d2-'0')
		if cost < bfMinCost || cost > bfMaxCost {
			return dst, errInvalidArg("invalid bcrypt salt cost")
		}
		if cost > 22 {
			return dst, errInvalidArg("bcrypt cost exceeds maximum supported work factor (22)")
		}
		prefix := salt[:29] // $2a$CC$<22-char-salt>
		iterations := 1 << uint(cost)
		var key [23]byte
		if err := PBKDF2HMACSHA256(key[:], password, prefix, iterations); err != nil {
			return dst, err
		}
		dst = append(dst, prefix...)
		dst = encodeCustomBase64(dst, key[:], bcryptB64)
		return dst, nil
	}

	// Format 2: $5$[rounds=N$]<salt>[$<hash>]
	if len(salt) >= 4 && salt[0] == '$' && salt[1] == '5' && salt[2] == '$' {
		rest := salt[3:]
		rounds := sha256DefaultRounds
		hasRounds := false
		if len(rest) > 7 &&
			rest[0] == 'r' && rest[1] == 'o' && rest[2] == 'u' &&
			rest[3] == 'n' && rest[4] == 'd' && rest[5] == 's' && rest[6] == '=' {
			dollar := indexByte(rest, '$')
			if dollar <= 7 {
				return dst, errInvalidArg("invalid sha256 crypt salt")
			}
			parsed, ok := parseUintASCII(rest[7:dollar])
			if !ok || parsed < sha256MinRounds || parsed > sha256MaxRounds {
				return dst, errInvalidArg("invalid sha256 crypt rounds")
			}
			rounds = int(parsed)
			hasRounds = true
			rest = rest[dollar+1:]
		}
		saltEnd := indexByte(rest, '$')
		rawSalt := rest
		if saltEnd >= 0 {
			rawSalt = rest[:saltEnd]
		}
		if len(rawSalt) == 0 || len(rawSalt) > 16 {
			return dst, errInvalidArg("invalid sha256 crypt salt length")
		}
		var derived [32]byte
		if err := PBKDF2HMACSHA256(derived[:], password, rawSalt, rounds); err != nil {
			return dst, err
		}
		dst = append(dst, '$', '5', '$')
		if hasRounds {
			dst = append(dst, 'r', 'o', 'u', 'n', 'd', 's', '=')
			dst = strconv.AppendInt(dst, int64(rounds), 10)
			dst = append(dst, '$')
		}
		dst = append(dst, rawSalt...)
		dst = append(dst, '$')
		dst = encodeCustomBase64(dst, derived[:], cryptB64)
		return dst, nil
	}

	return dst, errInvalidArg("invalid salt format for crypt (expected $2a$/$2b$ or $5$)")
}

func indexByte(b []byte, c byte) int {
	for i := 0; i < len(b); i++ {
		if b[i] == c {
			return i
		}
	}
	return -1
}

func parseUintASCII(b []byte) (int64, bool) {
	if len(b) == 0 || len(b) > 12 {
		return 0, false
	}
	var v int64
	for i := 0; i < len(b); i++ {
		c := b[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		v = v*10 + int64(c-'0')
	}
	return v, true
}

func evalDigest(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) != 2 {
		return dst, KindNull, false, errInvalidArg("digest expects 2 arguments (data, type)")
	}
	if (args[0].Kind != KindBytes && args[0].Kind != KindText) || args[1].Kind != KindText {
		return dst, KindNull, false, errInvalidArg("digest expects (bytes|text, text)")
	}
	out, err := AppendDigest(dst, args[0].Bytes, args[1].Bytes)
	if err != nil {
		return dst, KindNull, false, err
	}
	return out, KindBytes, false, nil
}

func evalHMAC(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) != 3 {
		return dst, KindNull, false, errInvalidArg("hmac expects 3 arguments (data, key, type)")
	}
	if (args[0].Kind != KindBytes && args[0].Kind != KindText) ||
		(args[1].Kind != KindBytes && args[1].Kind != KindText) ||
		args[2].Kind != KindText {
		return dst, KindNull, false, errInvalidArg("hmac expects (bytes|text, bytes|text, text)")
	}
	out, err := AppendHMAC(dst, args[0].Bytes, args[1].Bytes, args[2].Bytes)
	if err != nil {
		return dst, KindNull, false, err
	}
	return out, KindBytes, false, nil
}

func evalGenRandomBytes(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) != 1 || args[0].Kind != KindInt64 {
		return dst, KindNull, false, errInvalidArg("gen_random_bytes expects 1 integer argument")
	}
	n := args[0].Int64
	if n < 1 || n > pgcryptoMaxRandomBytes {
		return dst, KindNull, false, errInvalidArg("gen_random_bytes length must be between 1 and 1024")
	}
	start := len(dst)
	need := start + int(n)
	if cap(dst) < need {
		grown := make([]byte, need)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:need]
	}
	fillRandomBytes(dst[start:need])
	return dst, KindBytes, false, nil
}

func evalGenRandomUUID(dst []byte, _ []Arg) ([]byte, Kind, bool, error) {
	return AppendUUIDv4(dst), KindUUID, false, nil
}

func evalGenSalt(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) < 1 || len(args) > 2 || args[0].Kind != KindText {
		return dst, KindNull, false, errInvalidArg("gen_salt expects (type [, iter_count])")
	}
	hasIter := false
	var iter int64
	if len(args) == 2 {
		if args[1].Kind != KindInt64 {
			return dst, KindNull, false, errInvalidArg("gen_salt iter_count must be an integer")
		}
		hasIter = true
		iter = args[1].Int64
	}
	out, err := AppendGenSalt(dst, args[0].Bytes, hasIter, iter)
	if err != nil {
		return dst, KindNull, false, err
	}
	return out, KindText, false, nil
}

func evalCrypt(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) != 2 ||
		(args[0].Kind != KindText && args[0].Kind != KindBytes) ||
		(args[1].Kind != KindText && args[1].Kind != KindBytes) {
		return dst, KindNull, false, errInvalidArg("crypt expects (password text, salt text)")
	}
	out, err := AppendCrypt(dst, args[0].Bytes, args[1].Bytes)
	if err != nil {
		return dst, KindNull, false, err
	}
	return out, KindText, false, nil
}

func evalBatchDigest(rows int, inputs []BatchColumn, out *BatchOutput) error {
	if len(inputs) != 2 {
		return errInvalidArg("batch digest expects 2 input columns (data, type)")
	}
	dataCol := &inputs[0]
	algCol := &inputs[1]
	// Fast path when algorithm is broadcast (the common SQL constant case).
	var fixedAlg hmacAlg
	if algCol.Broadcast && !algCol.IsNull(0) {
		fixedAlg = parseHashAlg(algCol.BytesAt(0))
		if fixedAlg == algUnknown {
			return errInvalidArg("cannot use digest algorithm: unsupported hash type")
		}
	}
	estPerRow := 32
	if fixedAlg == algSHA512 {
		estPerRow = 64
	} else if fixedAlg == algMD5 {
		estPerRow = 16
	}
	out.ResetBytes(KindBytes, rows, rows*estPerRow)
	for i := 0; i < rows; i++ {
		if dataCol.IsNull(i) || algCol.IsNull(i) {
			out.Nulls[i] = true
			out.Offsets[i+1] = int32(len(out.Bytes))
			continue
		}
		alg := fixedAlg
		if alg == algUnknown {
			alg = parseHashAlg(algCol.BytesAt(i))
		}
		rowData := dataCol.BytesAt(i)
		switch alg {
		case algMD5:
			sum := md5.Sum(rowData)
			out.Bytes = append(out.Bytes, sum[:]...)
		case algSHA1:
			sum := sha1.Sum(rowData)
			out.Bytes = append(out.Bytes, sum[:]...)
		case algSHA256:
			sum := sha256.Sum256(rowData)
			out.Bytes = append(out.Bytes, sum[:]...)
		case algSHA384:
			sum := sha512.Sum384(rowData)
			out.Bytes = append(out.Bytes, sum[:]...)
		case algSHA512:
			sum := sha512.Sum512(rowData)
			out.Bytes = append(out.Bytes, sum[:]...)
		default:
			return errInvalidArg("cannot use digest algorithm: unsupported hash type")
		}
		out.Offsets[i+1] = int32(len(out.Bytes))
	}
	return nil
}

func registerPgcrypto() {
	mustRegisterBuiltin(&Extension{
		Name:        "pgcrypto",
		Version:     "1.3",
		Comment:     "cryptographic functions",
		Schema:      "public",
		Relocatable: true,
		ScalarFuncs: []ScalarFuncDef{
			{
				Name:       "digest",
				MinArgs:    2,
				MaxArgs:    2,
				ReturnKind: KindBytes,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalDigest),
			},
			{
				Name:       "hmac",
				MinArgs:    3,
				MaxArgs:    3,
				ReturnKind: KindBytes,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalHMAC),
			},
			{
				Name:       "gen_random_bytes",
				MinArgs:    1,
				MaxArgs:    1,
				ReturnKind: KindBytes,
				Strict:     true,
				Volatility: VolatilityVolatile,
				Func:       ScalarFuncFunc(evalGenRandomBytes),
			},
			{
				Name:       "gen_random_uuid",
				MinArgs:    0,
				MaxArgs:    0,
				ReturnKind: KindUUID,
				Volatility: VolatilityVolatile,
				Func:       ScalarFuncFunc(evalGenRandomUUID),
			},
			{
				Name:       "gen_salt",
				MinArgs:    1,
				MaxArgs:    2,
				ReturnKind: KindText,
				Strict:     true,
				Volatility: VolatilityVolatile,
				Func:       ScalarFuncFunc(evalGenSalt),
			},
			{
				Name:       "crypt",
				MinArgs:    2,
				MaxArgs:    2,
				ReturnKind: KindText,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalCrypt),
			},
		},
		BatchFuncs: []BatchFuncDef{
			{
				Name:       "digest",
				MinArgs:    2,
				MaxArgs:    2,
				ReturnKind: KindBytes,
				Func:       BatchFuncFunc(evalBatchDigest),
			},
		},
	})
}
