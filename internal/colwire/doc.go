// Package colwire is the columnar batch wire codec for query results.
//
// A stream sends one schema (column names and optional logical hints) and
// then any number of batches. Each batch is self-describing: every column
// carries its own physical kind and encoding, chosen per batch by a cost
// model over statistics gathered in one pass, so dynamically typed columns
// (query.Cell values of mixed kinds) need no schema-level type.
//
// # API
//
// Encoding (shard side):
//
//	var b colwire.Builder           // reusable; zero allocations in steady state
//	b.Reset(ncols)
//	for ... { b.AppendRow(cells) }  // or b.Append(col, cell); cells are copied
//	                                // (b.SetBorrow(true): zero-copy, cells and
//	                                // their bytes must stay valid until Reset)
//	// b.Rows() / b.EncodedSizeHint() let the caller cut batches early
//	out, err := b.AppendBatch(out[:0], colwire.Options{...})
//
// Decoding (gateway side):
//
//	var ws colwire.Workspace        // reusable; zero allocations in steady state
//	batch, err := colwire.ParseBatch(buf, &ws) // validates everything up front
//	cells = batch.DecodeRowMajor(cells)        // flat rows*cols, row-major
//	col   = batch.DecodeColumn(c, col)
//	cell := batch.Cell(r, c); null := batch.IsNull(r, c)
//	json  = batch.AppendJSON(r, c, json)       // legacy JSON spelling
//
// Decoded cells reproduce the source cells exactly as far as Kind and
// AppendJSON are concerned (byte-identical JSON). NULL and missing both
// decode to query.NullCell(). Cells BORROW memory: the input buffer for
// uncompressed batches, and the Workspace for LZ4 batches, template strings,
// raw-escaped strings, and exact-number cells. They stay valid while buf is
// unmodified and until ws parses another batch. DecodeRowMajorOwned and
// CellOwned copy into a caller arena instead. A Batch is read-only after
// ParseBatch and may be read concurrently; Builder and Workspace may not.
//
// ParseBatch never panics and never allocates more than DecodeLimits allow,
// whatever the input: every count, length, offset, bit width, dictionary
// code, run length, position, and padding byte is checked against the buffer
// and the limits before use. String UTF-8 and JSON syntax are additionally
// validated when Workspace.Validate is set.
//
// # Batch format (version 1)
//
// All fixed-width integers are little-endian. uvarint is LEB128
// (encoding/binary). zz(x) is the zigzag mapping of an int64. "Packed(n, w)"
// is n values of w bits (0..64) each, LSB-first, in exactly ceil(n*w/8)
// bytes. "pad8" is zero bytes up to the next offset that is a multiple of 8
// counted from the batch start; the header is 8 bytes, so body offsets are
// congruent modulo 8 and a decoder may view PLAIN vectors in place when the
// buffer itself is 8-byte aligned (this package does, on little-endian hosts).
//
//	batch   := header body
//	header  := version:u8 (=1) flags:u8 cols:u16 rows:u32
//	flags   := bits 0-1 compression: 0 none, 1 LZ4 block, 2 reserved (zstd),
//	           3 reserved; bits 2-7 must be zero
//	body    := column*cols                      (uncompressed)
//	         | rawLen:u32 lz4block              (LZ4: decompresses to rawLen
//	                                             bytes holding column*cols)
//
// The encoder compresses only when the body reaches Options.CompressThreshold
// (default 64 KiB) and LZ4 saves at least Options.MinCompressSavingPct
// (default 10%).
//
//	column  := kn:u8 [nulls] payload
//	kn      := kind (bits 0-3) | nullform<<4 (bits 4-5); bits 6-7 zero
//	kind    := 0 NULL   every row NULL; the column is this single byte
//	           1 BOOL   2 INT     3 FLOAT   4 STR    5 STRRAW
//	           6 NUMTEXT 7 JSON   8 MIXED
//	nullform:= 0 none (no NULLs)
//	           1 bitmap: ceil(rows/8) bytes, bit i set = row i NULL,
//	             padding bits zero
//	           2 positions: nnull:uvarint ivec(nnull) of strictly
//	             increasing NULL row indexes (chosen when nulls are sparse)
//	           A column with nulls must have 1 <= nnull < rows.
//
// Let nn = rows - nnull, the dense value count. Non-null values are stored
// densely in row order; payload is vec(kind, nn) or, for MIXED:
//
//	mixed   := k:u8 (2..7) kind:u8*k (strictly increasing value kinds)
//	           ivec(nn) tags (each < k: index of the value's kind)
//	           vec(kind_0, count_0) ... vec(kind_k-1, count_k-1)
//
// where count_i is the number of tags equal to i (each must be >= 1).
//
// Value kinds and what they hold (classification is exact, see Builder):
//
//	BOOL     booleans
//	INT      int64 whose source spelling is strconv.FormatInt (or none)
//	FLOAT    float64 whose source spelling is FormatFloat(f,'g',-1,64)
//	         (or none); -0, NaN, and Inf survive bit-exactly
//	STR      decoded string text whose source spelling is the canonical
//	         escaping that query.Cell.AppendJSON produces for text
//	STRRAW   any other string, kept as its exact quoted JSON spelling
//	NUMTEXT  any other number ("1.50", "1e2", 2^70), exact spelling
//	JSON     raw JSON object/array bytes
//
// Every vector starts with an encoding byte. n is known from context and
// never stored.
//
//	ivec(n)   (int64; also used for lengths, codes, positions, tags)
//	  0 CONST  zz(v):uvarint
//	  1 PLAIN  pad8 v:i64*n
//	  2 FOR    zz(min):uvarint w:u8 Packed(n, w) of v-min
//	  3 DELTA  zz(v0):uvarint zz(dmin):uvarint w:u8 Packed(n-1, w) of
//	           (v[i]-v[i-1])-dmin; arithmetic wraps modulo 2^64
//	  4 RLE    runs:uvarint (1..n) ivec(runs) values ivec(runs) lengths
//	           (each >= 1, summing to n)
//	  5 DICT   nd:uvarint (1..n) ivec(nd) dictionary ivec(n) codes (< nd)
//	  An ivec with n = 0 is empty (no encoding byte). At most 4 levels nest.
//
//	vec(INT, n)    = ivec(n)
//	vec(BOOL, n)   0 CONST b:u8 (0/1) | 7 BITMAP ceil(n/8) bytes
//	vec(FLOAT, n)
//	  0 CONST  bits:u64
//	  1 PLAIN  pad8 bits:u64*n
//	  5 DICT   nd:uvarint bits:u64*nd ivec(n) codes
//	  6 ALP    e:u8 (0..18) ivec(n) m  nexc:uvarint [ivec(nexc) positions
//	           (strictly increasing) bits:u64*nexc]
//	           value i = float64(m[i]) / 10^e, except at exception
//	           positions, which carry raw bits. Both operands are exact
//	           (|m| < 2^53, 10^e exact), so the single rounded division
//	           reproduces every value the encoder verified bit-exactly.
//	vec(STR|STRRAW|NUMTEXT|JSON, n)
//	  0 CONST  len:uvarint bytes
//	  1 PLAIN  ivec(n) lengths, then the concatenated bytes
//	  5 DICT   nd:uvarint ivec(nd) lengths, dictionary bytes, ivec(n) codes
//	  8 OFF32  pad8 (n+1) u32 offsets (0, nondecreasing), bytes
//	           (decoder support; the encoder emits it only when forced:
//	           bitpacked lengths are smaller and decode as fast)
//	  9 TEMPLATE (STR only)  width:u8 (1..64) mask:ceil(width/8) bytes
//	           template:width bytes nf:u8 ivec(n)*nf
//	           Every value is width bytes long. Bytes whose mask bit is
//	           clear are the template's literal bytes. Mask positions hold
//	           0 in the template and are ASCII digits in values; they are
//	           grouped into maximal runs of consecutive positions, each split
//	           left to right into fields of at most 4 digits; field f is the
//	           f-th ivec, each value < 10^len(f), rendered with leading
//	           zeros. Decoded bytes are capped at 32x the vector's encoded
//	           size. Example: ISO-8601 timestamps of one batch keep the
//	           shared "2024-03-" prefix as literal bytes and ship day, hour,
//	           minute, and second as small RLE/FOR fields (~1.5 B/value
//	           instead of 20).
//
// # Encoding choice
//
// For every vector the encoder computes exact or upper-bound sizes from one
// statistics pass (min, max, delta min/max, run count) plus an optional
// bounded dictionary pass (open addressing, abandoned as soon as the values
// look unique or the dictionary cannot beat the best size so far) and emits
// the smallest; ties prefer the faster decode (CONST, PLAIN, FOR, DELTA,
// RLE, DICT for integers; CONST, PLAIN, ALP, DICT for floats). Nested
// vectors (RLE runs, dictionary codes, string lengths, ALP integers,
// template fields) are chosen recursively the same way.
//
// # Schema format
//
//	schema := version:u8 (=1) cols:uvarint (name_len:uvarint name hint:u8)*cols
//
// Hints are opaque to the codec (see Hint).
//
// # Follow-ups not done here
//
// FSST or other symbol-table string compression (a large space win on free
// text, but it forces a decode copy per string, ~20-40 ns, versus borrowing
// in place), JSON key shredding/dictionaries for object columns (LZ4 already
// recovers most of the key repetition on large batches), zstd (flag value 2 is
// reserved), and SIMD unpack kernels (the encoder's integer statistics pass
// already has an AVX-512 kernel under GOEXPERIMENT=simd).
//
// # Encode fast paths
//
// Classification never parses a value twice when the cell says how it was
// spelled: query cells built from JSON carry a canonical/non-canonical flag
// (decided once at parse time by internal/numspell, an exact 128-bit
// shortest-round-trip check), so AppendRow routes canonical ints, floats and
// strings straight into typed lanes. Cells without the flag fall back to the
// exact check here. Strings are copied into never-moving slabs (or borrowed
// with SetBorrow), and dictionary, template and RLE statistics are gathered
// once and shared by the cost model.
package colwire
