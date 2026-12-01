# Unsafe-code boundary

VibeDB uses `unsafe` for pointer-free external storage, mapped byte views,
word/SIMD loads, and platform I/O. Unsafe code does not bypass validation: each
use must prove bounds, alignment, ownership, and lifetime.

## Review contract

1. Keep Go pointers out of pointer-free external storage.
2. Never retain a Go pointer as `uintptr` across a safe point.
3. Validate length, offset, alignment, and capacity before a typed view/load.
4. Keep the backing owner alive for the complete borrow.
5. Invalidate borrowed views before releasing the backing storage.
6. Provide a portable differential oracle for optimized code.
7. Run the matching race, checkptr, corruption, and lifecycle tests.

External or mapped memory can make RSS materially larger than Go `HeapAlloc`.
Borrowed bytes expire at the callback, snapshot, session, collection, mapping,
or I/O lifetime documented by the owning API.

## Source map

- `internal/storemem`
- `internal/storeio`
- `store/store_mapped_*` and `store/store_owned_documents.go`
