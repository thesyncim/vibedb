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
//	var p colwire.JSONPath              // object-member path pushdown
//	batch.CompileJSONPath(c, keys, &p)  // once per batch
//	val, ok := p.Append(r, val[:0])     // exact JSON of the member
//
// Decoded cells reproduce the source cells exactly as far as Kind and
// AppendJSON are concerned (byte-identical JSON). NULL and missing both
// decode to query.NullCell(). Cells BORROW memory: the input buffer for
// uncompressed batches, and the Workspace for LZ4 batches, template strings,
// raw-escaped strings, exact-number cells, and SHAPED JSON documents (which
// are reconstructed into the Workspace during ParseBatch, or on first cell
// access with Workspace.LazyJSON; AppendJSON and JSONPath of a lazy batch
// render straight from the leaf columns without materializing). They stay valid while buf is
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
//	 10 SHAPED   (JSON only) see below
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
// # SHAPED JSON vectors
//
// A SHAPED vector splits every document into a skeleton and leaf values.
// The skeleton is the document's exact bytes with each leaf value cut out
// and replaced by a marker byte: 0x01 for one value, 0x02 for the elements
// of an array of scalars written compactly (single commas, no whitespace
// inside the brackets; the brackets stay in the skeleton). Leaves are
// scalars, compact scalar arrays, and as single raw values any array with a
// container or whitespace inside, objects nested deeper than 16 levels,
// and root values that are not objects. Keys, punctuation, whitespace, and
// duplicate keys stay in the skeleton, so reconstruction is byte-exact.
// Documents with byte-identical skeletons share a shape; documents the
// encoder cannot or would rather not shape (invalid JSON, rare shapes) use a
// shape whose skeleton is the single byte 0x01 holding the whole document.
//
//	shaped := nshape:uvarint (1..min(n, 1024)) ivec(n) shape ids
//	          shape*nshape
//	shape  := skelLen:uvarint (<= 65536) skel  marker*m
//	          (m = count of 0x01/0x02 bytes in skel, <= 1024; every shape
//	          must be used by at least one document; rows = its count)
//	marker := leafvec(rows)                     for 0x01
//	        | ivec(rows) lens leafvec(sum lens) for 0x02 (lens >= 0)
//	leafvec(c) := empty when c = 0, else
//	          k:u8 (1..5) type:u8*k (strictly increasing)
//	          [ivec(c) tags, each < k, when k > 1] sub(type_i, count_i)*k
//	          (count_i = tags equal to i, each >= 1; leaf vectors start at
//	          nesting level 0)
//	sub(0 LIT, c) = ivec(c) codes: 0 null, 1 false, 2 true
//	sub(1 INT, c) = ivec(c)                canonical int64 spelling
//	sub(2 DEC, c) = ivec(c) ip ivec(c) fp ivec(c) s (1..18, |fp| < 10^s)
//	                text: "-" if ip < 0 or fp < 0, |ip|, ".", |fp| zero-padded
//	                to s digits (source -?(0|[1-9]\d*)\.\d*[1-9], <= 18 digits)
//	sub(3 STR, c) = vec(STR, c) the bytes between the quotes (no escapes)
//	sub(4 RAW, c) = vec(STR, c) any other value, exact bytes
//
// Document i is its shape's skeleton with marker j replaced by the value of
// leaf j at the document's rank within its shape (the number of earlier
// documents of the same shape); list elements follow the lens prefix sums.
// Reconstructed bytes and leaf values (list elements included) are each
// capped at 64 x the vector's encoded size + 64 KiB, and reconstructed bytes
// of all SHAPED vectors of a batch at DecodeLimits.MaxBodyBytes. The encoder
// emits SHAPED when it is smaller than the raw vector and, when whole-batch
// LZ4 is likely to apply, smaller than an LZ4 estimate of the raw vector
// (from a 16 KiB sample) or smaller after its own LZ4 pass.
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
// in place), SHAPED arrays of objects (element shapes) and leaf columns
// shared across shapes, zstd (flag value 2 is
// reserved), a borrowed-input Builder mode that avoids the copy into the
// builder, and SIMD unpack kernels.
package colwire
