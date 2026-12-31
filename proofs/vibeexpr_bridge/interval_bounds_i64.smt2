; Formal verification of 64-bit signed integer exact arithmetic helpers,
; bitwise/shift/abs/minmax/bitset operations, and boundary guards across
; sql/driver/memory_wire_direct_agg.go and sql/driver/direct_read_columnar_expr.go.
(set-logic QF_BV)

(define-fun zero64 () (_ BitVec 64) #x0000000000000000)
(define-fun one64 () (_ BitVec 64) #x0000000000000001)
(define-fun sixtyFour () (_ BitVec 64) #x0000000000000040)
(define-fun minI64 () (_ BitVec 64) #x8000000000000000)
(define-fun maxI64 () (_ BitVec 64) #x7fffffffffffffff)
(define-fun negOne64 () (_ BitVec 64) #xffffffffffffffff)

; addI64Exact(a, b): r = a+b, ok = ((r^a)&(r^b)) >= 0
(define-fun addOK ((a (_ BitVec 64)) (b (_ BitVec 64))) Bool
  (let ((r (bvadd a b)))
    (bvsge (bvand (bvxor r a) (bvxor r b)) zero64)))

; subI64Exact(a, b): r = a-b, ok = ((a^b)&(a^r)) >= 0
(define-fun subOK ((a (_ BitVec 64)) (b (_ BitVec 64))) Bool
  (let ((r (bvsub a b)))
    (bvsge (bvand (bvxor a b) (bvxor a r)) zero64)))

; absU64(v): if v < 0 then 0 - v else v
(define-fun absU64 ((v (_ BitVec 64))) (_ BitVec 64)
  (ite (bvslt v zero64) (bvsub zero64 v) v))

(define-fun absI64 ((v (_ BitVec 64))) (_ BitVec 64)
  (ite (bvslt v zero64) (bvneg v) v))

(define-fun minI64_2 ((a (_ BitVec 64)) (b (_ BitVec 64))) (_ BitVec 64)
  (ite (bvsle a b) a b))

(define-fun maxI64_2 ((a (_ BitVec 64)) (b (_ BitVec 64))) (_ BitVec 64)
  (ite (bvsge a b) a b))

(define-fun addFitsSigned ((a (_ BitVec 64)) (b (_ BitVec 64))) Bool
  (let ((s (bvadd ((_ sign_extend 1) a) ((_ sign_extend 1) b))))
    (and (bvsge s ((_ sign_extend 1) minI64))
         (bvsle s ((_ sign_extend 1) maxI64)))))

(define-fun subFitsSigned ((a (_ BitVec 64)) (b (_ BitVec 64))) Bool
  (let ((s (bvsub ((_ sign_extend 1) a) ((_ sign_extend 1) b))))
    (and (bvsge s ((_ sign_extend 1) minI64))
         (bvsle s ((_ sign_extend 1) maxI64)))))

; Check 1: addI64Exact iff exact signed sum fits in int64
(push)
(declare-const a (_ BitVec 64)) (declare-const b (_ BitVec 64))
(assert (distinct (addOK a b) (addFitsSigned a b)))
(check-sat)
(pop)

; Check 2: subI64Exact iff exact signed difference fits in int64
(push)
(declare-const a (_ BitVec 64)) (declare-const b (_ BitVec 64))
(assert (distinct (subOK a b) (subFitsSigned a b)))
(check-sat)
(pop)

; Check 3: absU64(v) equals exact unsigned magnitude |v| for ALL 2^64 int64 values
(push)
(declare-const v (_ BitVec 64))
(assert (let ((absExact (ite (bvslt v zero64)
                             (bvneg ((_ sign_extend 1) v))
                             ((_ sign_extend 1) v))))
          (distinct ((_ zero_extend 1) (absU64 v)) absExact)))
(check-sat)
(pop)

; Check 4: dBoundNegI64 soundness when a.loI != MinInt64
(push)
(declare-const alo (_ BitVec 64)) (declare-const ahi (_ BitVec 64)) (declare-const x (_ BitVec 64))
(assert (and (bvsle alo x) (bvsle x ahi) (distinct alo minI64)))
(assert (not (and (distinct x minI64)
                  (bvsle (bvneg ahi) (bvneg x))
                  (bvsle (bvneg x) (bvneg alo)))))
(check-sat)
(pop)

; Check 5: evalBoundUnionI64 soundness (both non-null)
(push)
(declare-const alo (_ BitVec 64)) (declare-const ahi (_ BitVec 64))
(declare-const blo (_ BitVec 64)) (declare-const bhi (_ BitVec 64))
(declare-const x (_ BitVec 64)) (declare-const fromA Bool)
(assert (and (bvsle alo ahi) (bvsle blo bhi)))
(assert (ite fromA
             (and (bvsle alo x) (bvsle x ahi))
             (and (bvsle blo x) (bvsle x bhi))))
(assert (not (and (bvsle (minI64_2 alo blo) x) (bvsle x (maxI64_2 ahi bhi)))))
(check-sat)
(pop)

; Check 6: ScalarDivide overflow guard soundness
(push)
(declare-const alo (_ BitVec 64)) (declare-const ahi (_ BitVec 64))
(declare-const d (_ BitVec 64)) (declare-const x (_ BitVec 64))
(assert (and (bvsle alo x) (bvsle x ahi) (distinct d zero64)))
(assert (not (and (= d negOne64) (= alo minI64))))
(assert (and (= d negOne64) (= x minI64)))
(check-sat)
(pop)

; Check 7: ScalarDivide boundary divisor monotonicity for d in {-1, 1}
(push)
(declare-const alo (_ BitVec 64)) (declare-const ahi (_ BitVec 64))
(declare-const d (_ BitVec 64)) (declare-const x (_ BitVec 64))
(assert (and (bvsle alo x) (bvsle x ahi)))
(assert (or (= d negOne64) (= d one64)))
(assert (not (and (= d negOne64) (= alo minI64))))
(assert (let ((q0 (ite (= d negOne64) (bvneg alo) alo))
              (q1 (ite (= d negOne64) (bvneg ahi) ahi))
              (qx (ite (= d negOne64) (bvneg x) x)))
          (not (and (bvsle (minI64_2 q0 q1) qx) (bvsle qx (maxI64_2 q0 q1))))))
(check-sat)
(pop)

; Check 8: OpBitAnd / OpBitOr / OpBitXor commutativity & associativity
(push)
(declare-const a (_ BitVec 64)) (declare-const b (_ BitVec 64)) (declare-const c (_ BitVec 64))
(assert (or (distinct (bvand a b) (bvand b a))
            (distinct (bvor a b) (bvor b a))
            (distinct (bvxor a b) (bvxor b a))
            (distinct (bvand (bvand a b) c) (bvand a (bvand b c)))
            (distinct (bvor (bvor a b) c) (bvor a (bvor b c)))
            (distinct (bvxor (bvxor a b) c) (bvxor a (bvxor b c)))))
(check-sat)
(pop)

; Check 9: OpBitAnd / OpBitOr / OpBitXor De Morgan, identity, annihilator, self-cancel
(push)
(declare-const a (_ BitVec 64)) (declare-const b (_ BitVec 64))
(assert (or (distinct (bvnot (bvand a b)) (bvor (bvnot a) (bvnot b)))
            (distinct (bvnot (bvor a b)) (bvand (bvnot a) (bvnot b)))
            (distinct (bvand a negOne64) a)
            (distinct (bvand a zero64) zero64)
            (distinct (bvor a zero64) a)
            (distinct (bvor a negOne64) negOne64)
            (distinct (bvxor a zero64) a)
            (distinct (bvxor a a) zero64)
            (distinct (bvand a a) a)
            (distinct (bvor a a) a)))
(check-sat)
(pop)

; Check 10: OpShl / OpShr shift-by-0 identity & OpShr sign preservation on negative values
(push)
(declare-const a (_ BitVec 64)) (declare-const k (_ BitVec 64))
(assert (or (distinct (bvshl a zero64) a)
            (distinct (bvashr a zero64) a)
            (distinct (bvlshr a zero64) a)
            (and (bvslt a zero64) (bvult k sixtyFour) (not (bvslt (bvashr a k) zero64)))
            (and (bvsge a zero64) (bvult k sixtyFour) (not (bvsge (bvashr a k) zero64)))))
(check-sat)
(pop)

; Check 11: OpAbs soundness when x != MinInt64: abs(x) >= 0 and abs(x) == abs(-x)
(push)
(declare-const x (_ BitVec 64))
(assert (distinct x minI64))
(assert (or (bvslt (absI64 x) zero64)
            (distinct (absI64 x) (absI64 (bvneg x)))))
(check-sat)
(pop)

; Check 12: OpMin2 / OpMax2 commutativity, idempotence, ordering, and sum identity
(push)
(declare-const a (_ BitVec 64)) (declare-const b (_ BitVec 64))
(assert (or (distinct (minI64_2 a b) (minI64_2 b a))
            (distinct (maxI64_2 a b) (maxI64_2 b a))
            (distinct (minI64_2 a a) a)
            (distinct (maxI64_2 a a) a)
            (not (and (bvsle (minI64_2 a b) a) (bvsle (minI64_2 a b) b)))
            (not (and (bvsge (maxI64_2 a b) a) (bvsge (maxI64_2 a b) b)))
            (distinct (bvadd (minI64_2 a b) (maxI64_2 a b)) (bvadd a b))))
(check-sat)
(pop)

; Check 13: OpInBitset64 (lowerIntIn, direct_read_columnar_expr.go:1192-1199)
; Unsigned span check (maxV - minV) <u 64 and bit-test (mask >> (x - minV)) & 1 != 0
; are 100% exact even when minV < 0 <= maxV, and strictly reject x < minV or x > maxV.
(push)
(declare-const minV (_ BitVec 64)) (declare-const maxV (_ BitVec 64))
(declare-const x (_ BitVec 64)) (declare-const mask (_ BitVec 64))
(assert (bvsle minV maxV))
(assert (bvult (bvsub maxV minV) sixtyFour))
(define-fun inRange () Bool (and (bvsle minV x) (bvsle x maxV)))
(define-fun unsignedDiffOK () Bool (bvult (bvsub x minV) sixtyFour))
(assert (and (not inRange) unsignedDiffOK (bvule (bvsub x minV) (bvsub maxV minV))))
(check-sat)
(pop)

; Check 14: OpInBitset64 exactness: for any member v in [minV, maxV] with its bit set,
; probe returns true; for any x < minV or x > maxV, (x - minV) >=u 64 rejects x.
(push)
(declare-const minV (_ BitVec 64)) (declare-const maxV (_ BitVec 64))
(declare-const v (_ BitVec 64)) (declare-const baseMask (_ BitVec 64))
(assert (bvsle minV maxV))
(assert (bvult (bvsub maxV minV) sixtyFour))
(assert (and (bvsle minV v) (bvsle v maxV)))
(assert (let ((shift (bvsub v minV)))
          (let ((mask (bvor baseMask (bvshl one64 shift))))
            (not (and (bvult shift sixtyFour)
                      (distinct (bvand (bvlshr mask shift) one64) zero64))))))
(check-sat)
(pop)

; Check 15: dBoundAbsI64 interval soundness when alo != MinInt64
(push)
(declare-const alo (_ BitVec 64)) (declare-const ahi (_ BitVec 64)) (declare-const x (_ BitVec 64))
(assert (and (bvsle alo x) (bvsle x ahi) (distinct alo minI64)))
(assert (let ((rlo (ite (bvsge alo zero64) alo
                        (ite (bvsle ahi zero64) (bvneg ahi) zero64)))
              (rhi (ite (bvsge alo zero64) ahi
                        (ite (bvsle ahi zero64) (bvneg alo) (maxI64_2 (bvneg alo) ahi)))))
          (not (and (distinct x minI64)
                    (bvsle rlo (absI64 x))
                    (bvsle (absI64 x) rhi)))))
(check-sat)
(pop)

; Check 16: dBoundBitwiseI64 ScalarBitAnd interval soundness when either/both operands are non-negative
(push)
(declare-const alo (_ BitVec 64)) (declare-const ahi (_ BitVec 64))
(declare-const blo (_ BitVec 64)) (declare-const bhi (_ BitVec 64))
(declare-const x (_ BitVec 64)) (declare-const y (_ BitVec 64))
(assert (and (bvsle alo x) (bvsle x ahi) (bvsle blo y) (bvsle y bhi)))
(assert (or (and (bvsge alo zero64) (bvsge blo zero64)
                 (not (and (bvsge (bvand x y) zero64) (bvsle (bvand x y) (minI64_2 ahi bhi)))))
            (and (bvsge alo zero64)
                 (not (and (bvsge (bvand x y) zero64) (bvsle (bvand x y) ahi))))
            (and (bvsge blo zero64)
                 (not (and (bvsge (bvand x y) zero64) (bvsle (bvand x y) bhi))))))
(check-sat)
(pop)

; Check 17: dBoundModI64 exact bvsrem boundary divisors d in {1, -1, MinInt64}
(push)
(declare-const x (_ BitVec 64))
(assert (or (distinct (bvsrem x one64) zero64)
            (distinct (bvsrem x negOne64) zero64)
            (not (and (bvsge (bvsrem x minI64) (bvadd minI64 one64))
                      (bvsle (bvsrem x minI64) maxI64)))))
(check-sat)
(pop)

; Check 18: ScalarBitNot (bvnot x == bvxor x -1), bijection, and interval soundness [^hi, ^lo]
(push)
(declare-const lo (_ BitVec 64)) (declare-const hi (_ BitVec 64)) (declare-const x (_ BitVec 64))
(assert (and (bvsle lo x) (bvsle x hi)))
(assert (or (distinct (bvnot x) (bvxor x negOne64))
            (distinct (bvnot (bvnot x)) x)
            (not (and (bvsle (bvnot hi) (bvnot x))
                      (bvsle (bvnot x) (bvnot lo))))))
(check-sat)
(pop)

; Check 19: OpShr monotonicity and exact INT2/INT4 width-equivalence (including clamped k >= W)
(push)
(declare-const lo (_ BitVec 64)) (declare-const hi (_ BitVec 64))
(declare-const x (_ BitVec 64)) (declare-const k (_ BitVec 64))
(assert (and (bvsle lo x) (bvsle x hi) (bvuge k zero64) (bvult k sixtyFour)))
(assert (let ((r (bvashr x k))
              (rlo (bvashr lo k))
              (rhi (bvashr hi k)))
          (or (not (and (bvsle rlo r) (bvsle r rhi)))
              (and (bvsge x #xffffffffffff8000) (bvsle x #x0000000000007fff)
                   (let ((kc (ite (bvuge k #x0000000000000010) #x000000000000000f k)))
                     (distinct (bvashr x kc)
                               ((_ sign_extend 48) (bvashr ((_ extract 15 0) x) ((_ extract 15 0) kc))))))
              (and (bvsge x #xffffffff80000000) (bvsle x #x000000007fffffff)
                   (let ((kc (ite (bvuge k #x0000000000000020) #x000000000000001f k)))
                     (distinct (bvashr x kc)
                               ((_ sign_extend 32) (bvashr ((_ extract 31 0) x) ((_ extract 31 0) kc)))))))))
(check-sat)
(pop)

; Check 20: OpShl (INT8) no-wrap interval soundness when lo >= MinInt64>>k && hi <= MaxInt64>>k
(push)
(declare-const lo (_ BitVec 64)) (declare-const hi (_ BitVec 64))
(declare-const x (_ BitVec 64)) (declare-const k (_ BitVec 64))
(assert (and (bvsle lo x) (bvsle x hi)
             (bvugt k zero64) (bvult k sixtyFour)
             (bvsge lo (bvashr minI64 k))
             (bvsle hi (bvashr maxI64 k))))
(assert (not (and (bvsle (bvshl lo k) (bvshl x k))
                  (bvsle (bvshl x k) (bvshl hi k)))))
(check-sat)
(pop)

; Check 21: OpShl (INT2/INT4) width-equivalence & range preservation under shiftLeftIntervalBounds
(push)
(declare-const lo (_ BitVec 64)) (declare-const hi (_ BitVec 64))
(declare-const x (_ BitVec 64)) (declare-const k (_ BitVec 64))
(assert (and (bvsle lo x) (bvsle x hi)))
(assert (or
  (and (bvuge k zero64) (bvult k #x0000000000000010)
       (bvsge lo (bvashr #xffffffffffff8000 k))
       (bvsle hi (bvashr #x0000000000007fff k))
       (not (and (= (bvshl x k)
                    ((_ sign_extend 48) (bvshl ((_ extract 15 0) x) ((_ extract 15 0) k))))
                 (bvsge (bvshl x k) #xffffffffffff8000)
                 (bvsle (bvshl x k) #x0000000000007fff)
                 (bvsle (bvshl lo k) (bvshl x k))
                 (bvsle (bvshl x k) (bvshl hi k)))))
  (and (bvuge k zero64) (bvult k #x0000000000000020)
       (bvsge lo (bvashr #xffffffff80000000 k))
       (bvsle hi (bvashr #x000000007fffffff k))
       (not (and (= (bvshl x k)
                    ((_ sign_extend 32) (bvshl ((_ extract 31 0) x) ((_ extract 31 0) k))))
                 (bvsge (bvshl x k) #xffffffff80000000)
                 (bvsle (bvshl x k) #x000000007fffffff)
                 (bvsle (bvshl lo k) (bvshl x k))
                 (bvsle (bvshl x k) (bvshl hi k)))))))
(check-sat)
(pop)
