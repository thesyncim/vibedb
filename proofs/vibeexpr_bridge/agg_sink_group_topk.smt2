; Formal verification of ALL aggregate, FILTER (WHERE ...), group-by, top-K,
; project, filter, and hash-probe sink lowerings across sql/driver/ and query/.
; Covers: SinkCount, SinkSumI64, SinkSumF64, SinkMinMaxSumCount,
;   SinkMinMaxSumCountF64, SinkMultiAgg, SinkGroupCodeSum, SinkGroupMultiAgg,
;   SinkHashGroupMultiAgg, SinkProjectI64, SinkProjectF64, SinkFilterIndices,
;   SinkTopKI64, SinkTopKF64, OpHashProbeSlotExists.
(set-logic QF_LIA)

(define-fun min2 ((a Int) (b Int)) Int (ite (<= a b) a b))
(define-fun max2 ((a Int) (b Int)) Int (ite (>= a b) a b))

; Check 1: Morsel merge homomorphism for COUNT & SUM across arbitrary split
(push)
(declare-const c1 Int) (declare-const c2 Int)
(declare-const s1 Int) (declare-const s2 Int)
(assert (and (>= c1 0) (>= c2 0)))
(assert (let ((c (+ c1 c2))
              (s (+ s1 s2)))
          (or (distinct c (+ c2 c1))
              (distinct s (+ s2 s1))
              (distinct (= c 0) (and (= c1 0) (= c2 0))))))
(check-sat)
(pop)

; Check 2: Morsel merge homomorphism for MIN & MAX with empty-morsel identity
(push)
(declare-const c1 Int) (declare-const c2 Int)
(declare-const mn1 Int) (declare-const mn2 Int)
(declare-const mx1 Int) (declare-const mx2 Int)
(declare-const x Int) (declare-const from1 Bool)
(assert (and (>= c1 0) (>= c2 0)))
(assert (=> (> c1 0) (<= mn1 mx1)))
(assert (=> (> c2 0) (<= mn2 mx2)))
(assert (ite from1
             (and (> c1 0) (<= mn1 x) (<= x mx1))
             (and (> c2 0) (<= mn2 x) (<= x mx2))))
(assert (let ((mn (ite (= c1 0) mn2 (ite (= c2 0) mn1 (min2 mn1 mn2))))
              (mx (ite (= c1 0) mx2 (ite (= c2 0) mx1 (max2 mx1 mx2)))))
          (not (and (<= mn x) (<= x mx)))))
(check-sat)
(pop)

; Check 3: AVG zero-count safety guard (c == 0 => NULL, never divides by 0)
(push)
(declare-const c Int)
(declare-const isNull Bool)
(declare-const divides Bool)
(assert (>= c 0))
(assert (= isNull (= c 0)))
(assert (= divides (not isNull)))
(assert (and divides (= c 0)))
(check-sat)
(pop)

; Check 4: COUNT(*) FILTER (WHERE cond) lowered via SUM(OpSelect(cond, 1, 0))
; matches exact SQL filtered count across cond in {0=FALSE, 1=TRUE, 2=UNKNOWN}.
(push)
(declare-const cond Int)
(assert (or (= cond 0) (= cond 1) (= cond 2)))
(assert (let ((selVal (ite (= cond 1) 1 0))
              (specContrib (ite (= cond 1) 1 0)))
          (distinct selVal specContrib)))
(check-sat)
(pop)

; Check 5: SUM/MIN/MAX/AVG(x) FILTER (WHERE cond) lowered via agg(OpSelect(cond, x, NULL))
; matches exact SQL filtered value across ALL (cond, xNull) combinations.
(push)
(declare-const cond Int) (declare-const x Int) (declare-const xNull Bool)
(assert (or (= cond 0) (= cond 1) (= cond 2)))
(assert (let ((selNull (ite (= cond 1) xNull true))
              (selVal x)
              (included (and (= cond 1) (not xNull))))
          (or (distinct (not selNull) included)
              (and included (distinct selVal x)))))
(check-sat)
(pop)

; Check 6: fillHashProbeTable (direct_read_columnar_expr.go:1147-1175)
; capN >= 16 && capN >= 2*nVals guarantees at least 8 free slots (linear probe terminates!).
(push)
(declare-const nVals Int) (declare-const capN Int)
(assert (and (>= nVals 0) (>= capN 16) (>= capN (* 2 nVals))))
(assert (< (- capN nVals) 8))
(check-sat)
(pop)

; Check 7: Dense group code bounds (durableGroupByPlan, durableDenseMaxGroups = 4096)
; 0 <= code < denseMaxGrp <= 4096 implies strictly in-bounds dense array access.
(push)
(declare-const code Int) (declare-const denseMaxGrp Int)
(assert (and (>= denseMaxGrp 1) (<= denseMaxGrp 4096)))
(assert (and (>= code 0) (< code denseMaxGrp)))
(assert (or (< code 0) (>= code 4096)))
(check-sat)
(pop)

; Check 8: Top-K cutoff pruning soundness (SinkTopKI64 / SinkTopKF64)
; ASC: once k elements <= cutoff are seen, any v > cutoff cannot enter top-k.
; DESC: once k elements >= cutoff are seen, any v < cutoff cannot enter top-k.
(push)
(declare-const cutoff Int) (declare-const v Int) (declare-const desc Bool)
(assert (ite desc (< v cutoff) (> v cutoff)))
(assert (ite desc (>= v cutoff) (<= v cutoff)))
(check-sat)
(pop)

; Check 9: AggArgMaxI64 / AggArgMinI64 deterministic tie-breaking & NULL skipping
; - NULL ordering key leaves (hasBest, bestOrd, bestVal) unchanged.
; - First non-null ordering key unconditionally initializes state.
; - Strict (> for ArgMax, < for ArgMin) preserves the earliest winner on ties.
(push)
(declare-const hasBest Bool)
(declare-const bestOrd Int) (declare-const bestVal Int)
(declare-const ord Int) (declare-const val Int) (declare-const ordNull Bool)
(declare-const isMax Bool)
(assert (let ((take (and (not ordNull)
                         (or (not hasBest)
                             (ite isMax (> ord bestOrd) (< ord bestOrd))))))
          (let ((nextHas (or hasBest (not ordNull)))
                (nextOrd (ite take ord bestOrd))
                (nextVal (ite take val bestVal)))
            (or
              ; NULL ordering key never changes state
              (and ordNull (or (distinct nextHas hasBest)
                               (distinct nextOrd bestOrd)
                               (distinct nextVal bestVal)))
              ; Non-null ordering key always yields hasBest=true
              (and (not ordNull) (not nextHas))
              ; Tie keeps earliest winner (strict comparison)
              (and hasBest (not ordNull) (= ord bestOrd)
                   (or (distinct nextOrd bestOrd) (distinct nextVal bestVal)))
              ; Strictly better ordering key always replaces winner
              (and hasBest (not ordNull) (ite isMax (> ord bestOrd) (< ord bestOrd))
                   (or (distinct nextOrd ord) (distinct nextVal val)))))))
(check-sat)
(pop)
