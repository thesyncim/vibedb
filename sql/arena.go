package sql

// The parse arena.
//
// This is query/compiler.go's chunkArena, applied to the same problem one layer
// earlier. It is duplicated rather than shared because it is unexported there
// and because exporting an allocator from query purely to let the parser borrow
// it would make an internal storage strategy part of that package's API. The
// invariant it exists to hold is identical and worth restating: an AST is a
// graph of interior pointers — a *PathExpr inside a ResultColumn, a []*Expr
// inside an Expr, a string viewing interned bytes — and an append-grown backing
// array moves out from under every one of them when it reallocates, leaving a
// tree whose nodes alias storage the parser has since handed to someone else. A
// chunk is never resized once allocated, so growth only appends a chunk and
// every pointer already issued stays valid until the arena is rewound.
//
// Unlike query's compiler this has no one-shot "allocate each object exactly"
// mode. There, the one-shot path is a package-level front end whose plan
// outlives the compiler, so the tail of every partly filled chunk is waste that
// is never recovered. Here the one-shot [Parse] is a convenience wrapper whose
// arena dies with the statement, and interning identifiers one heap allocation
// at a time would be strictly worse than filling a chunk. One strategy is
// therefore enough, and one strategy is one thing to get right.

const defaultFirstChunk = 8

// The first chunk has a direct slice header. Ordinary statements use it
// without allocating or indexing a chunk directory. Later chunks double and
// stay in the directory for subsequent parses.
type chunkArena[T any] struct {
	head   []T
	chunks [][]T // overflow only
	at     int   // zero for head, otherwise one-based index in chunks
	used   int
	first  int // initial capacity when head is not preallocated
}

// alloc reserves n zeroed elements. Zeroing matters: chunk storage is reused
// across parses, and a field left behind from the previous statement — a
// negated flag, say — would produce a tree that reads as valid and means
// something else.
func (a *chunkArena[T]) alloc(n int) []T {
	out := a.allocDirty(n)
	clear(out)
	return out
}

// allocDirty reserves n elements without zeroing, for the callers that
// overwrite every element before anyone can read it.
func (a *chunkArena[T]) allocDirty(n int) []T {
	if n <= 0 {
		return nil
	}
	if a.at == 0 && n <= len(a.head)-a.used {
		start := a.used
		a.used += n
		return a.head[start:a.used:a.used]
	}
	return a.reserve(n)
}

func (a *chunkArena[T]) reserve(n int) []T {
	if a.head == nil {
		size := a.first
		if size == 0 {
			size = defaultFirstChunk
		}
		for size < n {
			size *= 2
		}
		a.head = make([]T, size)
		a.used = n
		return a.head[:n:n]
	}
	if a.at == 0 {
		a.at, a.used = 1, 0
	}
	for a.at <= len(a.chunks) {
		chunk := a.chunks[a.at-1]
		if n <= len(chunk)-a.used {
			start := a.used
			a.used += n
			return chunk[start:a.used:a.used]
		}
		a.at++
		a.used = 0
	}
	size := len(a.head) * 2
	if len(a.chunks) != 0 {
		size = len(a.chunks[len(a.chunks)-1]) * 2
	} else if a.first > size {
		size = a.first
	}
	for size < n {
		size *= 2
	}
	chunk := make([]T, size)
	a.chunks = append(a.chunks, chunk)
	a.used = n
	return chunk[:n:n]
}

// one reserves a single zeroed element and returns a pointer to it.
func (a *chunkArena[T]) one() *T {
	return &a.alloc(1)[0]
}

// rewind returns every chunk to unused without freeing any of it. Every slice
// and pointer previously handed out is invalid from here on; that invalidation
// is the Parser's documented contract.
func (a *chunkArena[T]) rewind() {
	a.at = 0
	a.used = 0
}

// tail lends unused space for one run of unknown length. The caller must
// finish the run before allocating anything else in this arena.
func (a *chunkArena[T]) tail() []T {
	chunk := a.head
	if a.at != 0 {
		chunk = a.chunks[a.at-1]
	}
	return chunk[a.used:a.used:len(chunk)]
}

// extendRun moves only the unpublished run when it outgrows its chunk.
func (a *chunkArena[T]) extendRun(run []T, v T) []T {
	if len(run) == cap(run) {
		a.reserve(len(run) + 1)
		a.used = 0
		next := a.tail()[:len(run)]
		copy(next, run)
		clear(run)
		run = next
	}
	return append(run, v)
}
