; Formal verification of ordered-key bit encodings (sql/driver/analyze.go,
; sql/driver/analyze_scalar.go) and pkIntBoundsOK (sql/driver/composite_point.go).
(set-logic QF_BV)

(define-fun signMask64 () (_ BitVec 64) #x8000000000000000)

; int64OrderKey(v) = v ^ (1 << 63)
(define-fun int64OrderKey ((v (_ BitVec 64))) (_ BitVec 64)
  (bvxor v signMask64))

; float64OrderKey(bits) and inverse vcs1NumericValue float branch (analyze.go:636)
(define-fun float64OrderKey ((b (_ BitVec 64))) (_ BitVec 64)
  (ite (= (bvand b signMask64) #x0000000000000000)
       (bvxor b signMask64)
       (bvnot b)))

(define-fun float64OrderKeyInv ((k (_ BitVec 64))) (_ BitVec 64)
  (ite (distinct (bvand k signMask64) #x0000000000000000)
       (bvxor k signMask64)
       (bvnot k)))

; Check 1: int64OrderKey is a strict order isomorphism: a <s b iff key(a) <u key(b)
(push)
(declare-const a (_ BitVec 64))
(declare-const b (_ BitVec 64))
(assert (distinct (bvslt a b) (bvult (int64OrderKey a) (int64OrderKey b))))
(check-sat)
(pop)

; Check 2: int64OrderKey is an involution (hence bijective & injective)
(push)
(declare-const a (_ BitVec 64))
(assert (distinct (int64OrderKey (int64OrderKey a)) a))
(check-sat)
(pop)

; Check 3: float64OrderKeyInv is exact left-inverse of float64OrderKey (all 2^64 bit patterns)
(push)
(declare-const b (_ BitVec 64))
(assert (distinct (float64OrderKeyInv (float64OrderKey b)) b))
(check-sat)
(pop)

; Check 4: float64OrderKey is exact right-inverse of float64OrderKeyInv (bijective)
(push)
(declare-const k (_ BitVec 64))
(assert (distinct (float64OrderKey (float64OrderKeyInv k)) k))
(check-sat)
(pop)

; Check 5: pkIntBoundsOK(pkKindInt4, v): v == int64(int32(v)) iff v in [-2^31, 2^31-1]
(push)
(declare-const v (_ BitVec 64))
(define-fun ok4 ((x (_ BitVec 64))) Bool
  (= x ((_ sign_extend 32) ((_ extract 31 0) x))))
(define-fun inI32 ((x (_ BitVec 64))) Bool
  (and (bvsge x #xffffffff80000000) (bvsle x #x000000007fffffff)))
(assert (distinct (ok4 v) (inI32 v)))
(check-sat)
(pop)

; Check 6: pkIntBoundsOK(pkKindInt2, v): v == int64(int16(v)) iff v in [-2^15, 2^15-1]
(push)
(declare-const v (_ BitVec 64))
(define-fun ok2 ((x (_ BitVec 64))) Bool
  (= x ((_ sign_extend 48) ((_ extract 15 0) x))))
(define-fun inI16 ((x (_ BitVec 64))) Bool
  (and (bvsge x #xffffffffffff8000) (bvsle x #x0000000000007fff)))
(assert (distinct (ok2 v) (inI16 v)))
(check-sat)
(pop)

; Check 7: Composite (int64, u1, u2) lexicographic order preservation via sign-flipped lead
; If a0 <s b0 then key(a0) <u key(b0) regardless of u1/u2;
; if a0 == b0 then order reduces strictly to (u1, u2).
(push)
(declare-const a0 (_ BitVec 64)) (declare-const b0 (_ BitVec 64))
(declare-const au1 (_ BitVec 64)) (declare-const bu1 (_ BitVec 64))
(declare-const au2 (_ BitVec 64)) (declare-const bu2 (_ BitVec 64))
(define-fun lexKeyLT () Bool
  (or (bvult (int64OrderKey a0) (int64OrderKey b0))
      (and (= (int64OrderKey a0) (int64OrderKey b0))
           (or (bvult au1 bu1)
               (and (= au1 bu1) (bvult au2 bu2))))))
(define-fun lexValLT () Bool
  (or (bvslt a0 b0)
      (and (= a0 b0)
           (or (bvult au1 bu1)
               (and (= au1 bu1) (bvult au2 bu2))))))
(assert (distinct lexKeyLT lexValLT))
(check-sat)
(pop)
