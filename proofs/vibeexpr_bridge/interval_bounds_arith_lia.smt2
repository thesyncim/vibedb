; Exact mathematical integer interval-bound soundness over [-2^63, 2^63-1]
; (QF_LIA — deterministic millisecond solving, compositionally linked to
; addI64Exact/subI64Exact bit-vector equivalence in interval_bounds_i64.smt2).
(set-logic QF_LIA)

(define-const minI64 Int (- 9223372036854775808))
(define-const maxI64 Int 9223372036854775807)
(define-fun inI64 ((x Int)) Bool (and (<= minI64 x) (<= x maxI64)))
(define-fun min2 ((a Int) (b Int)) Int (ite (<= a b) a b))
(define-fun max2 ((a Int) (b Int)) Int (ite (>= a b) a b))

; Check 1: ScalarAdd (dBoundBinI64 +) interval soundness & no-overflow guarantee
(push)
(declare-const alo Int) (declare-const ahi Int)
(declare-const blo Int) (declare-const bhi Int)
(declare-const x Int) (declare-const y Int)
(assert (and (inI64 alo) (inI64 ahi) (inI64 blo) (inI64 bhi)))
(assert (and (<= alo x) (<= x ahi) (<= blo y) (<= y bhi)))
(assert (and (inI64 (+ alo blo)) (inI64 (+ ahi bhi))))
(assert (not (and (inI64 (+ x y))
                  (<= (+ alo blo) (+ x y))
                  (<= (+ x y) (+ ahi bhi)))))
(check-sat)
(pop)

; Check 2: ScalarSubtract (dBoundBinI64 -) interval soundness & no-overflow guarantee
(push)
(declare-const alo Int) (declare-const ahi Int)
(declare-const blo Int) (declare-const bhi Int)
(declare-const x Int) (declare-const y Int)
(assert (and (inI64 alo) (inI64 ahi) (inI64 blo) (inI64 bhi)))
(assert (and (<= alo x) (<= x ahi) (<= blo y) (<= y bhi)))
(assert (and (inI64 (- alo bhi)) (inI64 (- ahi blo))))
(assert (not (and (inI64 (- x y))
                  (<= (- alo bhi) (- x y))
                  (<= (- x y) (- ahi blo)))))
(check-sat)
(pop)

; Check 3: dBoundNegI64 soundness when a.loI != MinInt64
(push)
(declare-const alo Int) (declare-const ahi Int) (declare-const x Int)
(assert (and (inI64 alo) (inI64 ahi) (<= alo x) (<= x ahi) (distinct alo minI64)))
(assert (not (and (inI64 (- x)) (<= (- ahi) (- x)) (<= (- x) (- alo)))))
(check-sat)
(pop)

; Check 4: evalBoundUnionI64 (dBoundSelectI64, dBoundCoalesceI64, dBoundMinMaxI64)
(push)
(declare-const alo Int) (declare-const ahi Int)
(declare-const blo Int) (declare-const bhi Int)
(declare-const x Int) (declare-const fromA Bool)
(assert (and (<= alo ahi) (<= blo bhi)))
(assert (ite fromA
             (and (<= alo x) (<= x ahi))
             (and (<= blo x) (<= x bhi))))
(assert (not (and (<= (min2 alo blo) x) (<= x (max2 ahi bhi)))))
(check-sat)
(pop)

; Check 5: dBoundNullIfI64 soundness (non-null output always equals input a)
(push)
(declare-const alo Int) (declare-const ahi Int)
(declare-const a Int) (declare-const b Int)
(declare-const outVal Int) (declare-const outNull Bool)
(assert (and (<= alo a) (<= a ahi)))
(assert (= outNull (= a b)))
(assert (=> (not outNull) (= outVal a)))
(assert (and (not outNull) (not (and (<= alo outVal) (<= outVal ahi)))))
(check-sat)
(pop)

; Check 6: dBoundConstI64 / dBoundParamI64 singleton interval soundness
(push)
(declare-const v Int) (declare-const lo Int) (declare-const hi Int)
(assert (and (= lo v) (= hi v)))
(assert (not (and (<= lo v) (<= v hi))))
(check-sat)
(pop)

; Check 7: dBoundModI64 general signed truncated-remainder interval soundness
(push)
(declare-const alo Int) (declare-const ahi Int)
(declare-const x Int) (declare-const d Int) (declare-const r Int)
(assert (and (inI64 alo) (inI64 ahi) (inI64 d) (distinct d 0)))
(assert (and (<= alo x) (<= x ahi)))
(define-fun ad () Int (ite (< d 0) (- d) d))
(define-fun lim () Int (- ad 1))
(assert (=> (or (= d 1) (= d (- 1))) (= r 0)))
(assert (=> (= d minI64) (ite (= x minI64) (= r 0) (= r x))))
(assert (=> (and (distinct d 1) (distinct d (- 1)) (distinct d minI64))
            (ite (>= x 0)
                 (and (<= 0 r) (<= r x) (<= r lim))
                 (and (<= x r) (<= r 0) (<= (- lim) r)))))
(define-fun rlo () Int
  (ite (or (= d 1) (= d (- 1))) 0
       (ite (= d minI64) (+ minI64 1)
            (ite (>= alo 0) 0
                 (ite (<= ahi 0) (max2 alo (- lim)) (- lim))))))
(define-fun rhi () Int
  (ite (or (= d 1) (= d (- 1))) 0
       (ite (= d minI64) maxI64
            (ite (>= alo 0) (min2 ahi lim)
                 (ite (<= ahi 0) 0 lim)))))
(assert (not (and (inI64 rlo) (inI64 rhi) (<= rlo r) (<= r rhi))))
(check-sat)
(pop)
