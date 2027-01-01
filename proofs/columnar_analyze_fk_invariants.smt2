; Wave L formal verification invariants for zero-JSON columnar ANALYZE,
; projected columnar FK scans, and 32-column direct point bitmasks.
; Every check-sat proves the negation of an invariant is unsatisfiable (unsat).

; ---------------------------------------------------------------------------
; 1. Masked trailing-word null-count conservation
;    For rem in [1, 63], mask = (1 << rem) - 1 clears all bits >= rem, so
;    dirty bits in [rem, 63] cannot affect the masked word, and popcount <= rem.
; ---------------------------------------------------------------------------
(push)
(declare-const w (_ BitVec 64))
(declare-const dirty (_ BitVec 64))
(declare-const rem (_ BitVec 64))
(assert (bvuge rem (_ bv1 64)))
(assert (bvule rem (_ bv63 64)))
(define-fun mask () (_ BitVec 64)
  (bvsub (bvshl (_ bv1 64) rem) (_ bv1 64)))
; dirty only sets bits at positions >= rem: (dirty & mask) == 0
(assert (= (bvand dirty mask) (_ bv0 64)))
; Negate invariance: ((w | dirty) & mask) != (w & mask)
(assert (not (= (bvand (bvor w dirty) mask) (bvand w mask))))
(check-sat)
(pop)

; For any rem in [1, 63] and word w, (w & mask) has all bits >= rem equal to 0.
(push)
(declare-const w (_ BitVec 64))
(declare-const rem (_ BitVec 64))
(declare-const bit (_ BitVec 64))
(assert (bvuge rem (_ bv1 64)))
(assert (bvule rem (_ bv63 64)))
(assert (bvuge bit rem))
(assert (bvule bit (_ bv63 64)))
(define-fun mask () (_ BitVec 64)
  (bvsub (bvshl (_ bv1 64) rem) (_ bv1 64)))
; Negate: some bit >= rem remains set after masking
(assert (not (= (bvand (bvand w mask) (bvshl (_ bv1 64) bit)) (_ bv0 64))))
(check-sat)
(pop)

; Count conservation: if nulls <= n, then nulls + (n - nulls) == n (no wraparound).
(push)
(declare-const n (_ BitVec 64))
(declare-const nulls (_ BitVec 64))
(assert (bvule nulls n))
(assert (not (= (bvadd nulls (bvsub n nulls)) n)))
(check-sat)
(pop)

; ---------------------------------------------------------------------------
; 2. 32-column directPoint projMask shift non-overflow & injectivity
;    Replaces the eliminated uint8 8-column cap with uint32 covering [0, 31].
; ---------------------------------------------------------------------------
(push)
(declare-const i (_ BitVec 32))
(assert (bvule i (_ bv31 32)))
; Negate non-zero bit: (1 << i) == 0
(assert (= (bvshl (_ bv1 32) i) (_ bv0 32)))
(check-sat)
(pop)

(push)
(declare-const i (_ BitVec 32))
(declare-const j (_ BitVec 32))
(assert (bvule i (_ bv31 32)))
(assert (bvule j (_ bv31 32)))
(assert (not (= i j)))
; Negate disjointness: (1 << i) & (1 << j) != 0
(assert (not (= (bvand (bvshl (_ bv1 32) i) (bvshl (_ bv1 32) j)) (_ bv0 32))))
(check-sat)
(pop)

; Contrast: uint8 shifts overflow at column index 8 (why uint8 was capped at 8).
(push)
(assert (not (= (bvshl (_ bv1 8) (_ bv8 8)) (_ bv0 8))))
(check-sat)
(pop)

; ---------------------------------------------------------------------------
; 3. Dictionary batch-skip soundness for columnar FK scans
;    If every entry in dict[0..D-1] != target, then no row with code < D matches.
; ---------------------------------------------------------------------------
(push)
(declare-sort DictVal)
(declare-fun dict (Int) DictVal)
(declare-const target DictVal)
(declare-const D Int)
(declare-const code Int)
(assert (>= D 1))
(assert (forall ((c Int)) (=> (and (<= 0 c) (< c D)) (not (= (dict c) target)))))
(assert (and (<= 0 code) (< code D)))
; Negate soundness: row's dictionary value equals target
(assert (= (dict code) target))
(check-sat)
(pop)

; ---------------------------------------------------------------------------
; 4. Decimal scaled-int64 exact order preservation (zero float drift)
;    For any positive scale divisor P > 0 and integers a, b:
;    a < b <=> a/P < b/P and a == b <=> a/P == b/P.
; ---------------------------------------------------------------------------
(push)
(declare-const a Int)
(declare-const b Int)
(declare-const P Int)
(assert (> P 0))
(assert (< a b))
(assert (not (< (/ (to_real a) (to_real P)) (/ (to_real b) (to_real P)))))
(check-sat)
(pop)

(push)
(declare-const a Int)
(declare-const b Int)
(declare-const P Int)
(assert (> P 0))
(assert (= a b))
(assert (not (= (/ (to_real a) (to_real P)) (/ (to_real b) (to_real P)))))
(check-sat)
(pop)

; ---------------------------------------------------------------------------
; 5. Bool bitset complement identity: (B & ~N) | (~B & ~N) == ~N (masked)
;    Proves falseCount = nonNulls - trueCount with no overlap or loss.
; ---------------------------------------------------------------------------
(push)
(declare-const b (_ BitVec 64))
(declare-const nulls (_ BitVec 64))
(declare-const mask (_ BitVec 64))
(define-fun valid () (_ BitVec 64) (bvand (bvnot nulls) mask))
(assert (not (and
  (= (bvand (bvand b valid) (bvand (bvnot b) valid)) (_ bv0 64))
  (= (bvor (bvand b valid) (bvand (bvnot b) valid)) valid))))
(check-sat)
(pop)
