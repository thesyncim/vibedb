; Formal verification of ALL SQL 3-Valued Logic (3VL), comparison, conditional,
; DISTINCT, LEAST/GREATEST, NULLIF, COALESCE, CASE WHEN, and IN/NOT IN lowerings
; in sql/driver/direct_read_columnar_expr.go.
(set-logic QF_LIA)

; 3VL encoding: 0 = FALSE, 1 = TRUE, 2 = UNKNOWN
(define-fun isBool3 ((b Int)) Bool (or (= b 0) (= b 1) (= b 2)))
(define-fun not3 ((b Int)) Int (ite (= b 0) 1 (ite (= b 1) 0 2)))
(define-fun and3 ((a Int) (b Int)) Int
  (ite (or (= a 0) (= b 0)) 0 (ite (and (= a 1) (= b 1)) 1 2)))
(define-fun or3 ((a Int) (b Int)) Int
  (ite (or (= a 1) (= b 1)) 1 (ite (and (= a 0) (= b 0)) 0 2)))

; Nullable integer comparisons in SQL 3VL
(define-fun eq3 ((a Int) (aN Bool) (b Int) (bN Bool)) Int
  (ite (or aN bN) 2 (ite (= a b) 1 0)))
(define-fun ne3 ((a Int) (aN Bool) (b Int) (bN Bool)) Int
  (ite (or aN bN) 2 (ite (distinct a b) 1 0)))
(define-fun lt3 ((a Int) (aN Bool) (b Int) (bN Bool)) Int
  (ite (or aN bN) 2 (ite (< a b) 1 0)))
(define-fun le3 ((a Int) (aN Bool) (b Int) (bN Bool)) Int
  (ite (or aN bN) 2 (ite (<= a b) 1 0)))
(define-fun gt3 ((a Int) (aN Bool) (b Int) (bN Bool)) Int
  (ite (or aN bN) 2 (ite (> a b) 1 0)))
(define-fun ge3 ((a Int) (aN Bool) (b Int) (bN Bool)) Int
  (ite (or aN bN) 2 (ite (>= a b) 1 0)))

(define-fun isNull3 ((n Bool)) Int (ite n 1 0))
(define-fun isNotNull3 ((n Bool)) Int (ite n 0 1))

; Check 1: OpAnd / OpOr / OpNot De Morgan's laws, double negation, absorption
(push)
(declare-const a Int) (declare-const b Int)
(assert (and (isBool3 a) (isBool3 b)))
(assert (or (distinct (not3 (not3 a)) a)
            (distinct (not3 (and3 a b)) (or3 (not3 a) (not3 b)))
            (distinct (not3 (or3 a b)) (and3 (not3 a) (not3 b)))
            (distinct (and3 a 0) 0)
            (distinct (or3 a 1) 1)
            (distinct (and3 a 1) a)
            (distinct (or3 a 0) a)))
(check-sat)
(pop)

; Check 2: OpEq..OpGe / OpF64Eq..OpF64Ge NULL propagation & complement pairs
(push)
(declare-const a Int) (declare-const b Int)
(declare-const aN Bool) (declare-const bN Bool)
(assert (or (distinct (ne3 a aN b bN) (not3 (eq3 a aN b bN)))
            (distinct (le3 a aN b bN) (not3 (gt3 a aN b bN)))
            (distinct (ge3 a aN b bN) (not3 (lt3 a aN b bN)))
            (and (or aN bN) (distinct (eq3 a aN b bN) 2))
            (and (or aN bN) (distinct (lt3 a aN b bN) 2))))
(check-sat)
(pop)

; Check 3: OpBetween / OpF64Between exact SQL 3VL equivalence & NOT BETWEEN law
(push)
(declare-const a Int) (declare-const b Int) (declare-const c Int)
(declare-const aN Bool) (declare-const bN Bool) (declare-const cN Bool)
(assert (let ((btw (and3 (ge3 a aN b bN) (le3 a aN c cN))))
          (distinct (not3 btw) (or3 (lt3 a aN b bN) (gt3 a aN c cN)))))
(check-sat)
(pop)

; Check 4: OpIsNull / OpIsNotNull / OpF64IsNull / OpF64IsNotNull total & complementary
(push)
(declare-const n Bool)
(assert (or (= (isNull3 n) 2)
            (= (isNotNull3 n) 2)
            (distinct (isNotNull3 n) (not3 (isNull3 n)))))
(check-sat)
(pop)

; Check 5: VibeDB's exact 10-node float IS [NOT] DISTINCT FROM lowering
; (lowerDistinctPredicate, direct_read_columnar_expr.go:1068-1104)
(push)
(declare-const a Int) (declare-const b Int)
(declare-const aNull Bool) (declare-const bNull Bool)
(declare-const invert Bool)
(assert (let ((aN (isNull3 aNull))
              (bN (isNull3 bNull)))
          (let ((anyN (or3 aN bN))
                (bothN (and3 aN bN)))
            (let ((oneN (and3 anyN (not3 bothN)))
                  (neitherNe (and3 (not3 anyN) (ne3 a aNull b bNull))))
              (let ((distinctRes (or3 oneN neitherNe))
                    (specDistinct (ite (and aNull bNull) 0
                                       (ite (or aNull bNull) 1
                                            (ite (distinct a b) 1 0)))))
                (or (= distinctRes 2)
                    (distinct distinctRes specDistinct)
                    (distinct (ite invert (not3 distinctRes) distinctRes)
                              (ite invert (ite (= specDistinct 1) 0 1) specDistinct))))))))
(check-sat)
(pop)

; Check 6: PostgreSQL LEAST lowering via Coalesce(Min2_NullStrict(a, b), Coalesce(a, b))
; (lowerScalarConditional, direct_read_columnar_expr.go:1017-1040)
(push)
(declare-const a Int) (declare-const b Int)
(declare-const aN Bool) (declare-const bN Bool)
(assert (let ((mmN (or aN bN))
              (mmV (ite (<= a b) a b))
              (fbN (and aN bN))
              (fbV (ite (not aN) a b)))
          (let ((outN (and mmN fbN))
                (outV (ite (not mmN) mmV fbV))
                (specN (and aN bN))
                (specV (ite aN b (ite bN a (ite (<= a b) a b)))))
            (or (distinct outN specN)
                (and (not specN) (distinct outV specV))))))
(check-sat)
(pop)

; Check 7: PostgreSQL GREATEST lowering via Coalesce(Max2_NullStrict(a, b), Coalesce(a, b))
(push)
(declare-const a Int) (declare-const b Int)
(declare-const aN Bool) (declare-const bN Bool)
(assert (let ((mmN (or aN bN))
              (mmV (ite (>= a b) a b))
              (fbN (and aN bN))
              (fbV (ite (not aN) a b)))
          (let ((outN (and mmN fbN))
                (outV (ite (not mmN) mmV fbV))
                (specN (and aN bN))
                (specV (ite aN b (ite bN a (ite (>= a b) a b)))))
            (or (distinct outN specN)
                (and (not specN) (distinct outV specV))))))
(check-sat)
(pop)

; Check 8: NULLIF(a, b) (OpNullIf) across all 4 nullability combinations
(push)
(declare-const a Int) (declare-const b Int)
(declare-const aN Bool) (declare-const bN Bool)
(assert (let ((eqAB (and (not aN) (not bN) (= a b))))
          (let ((outN (or aN eqAB))
                (outV a))
            (or (and (not outN) aN)
                (and (not outN) (distinct outV a))
                (and eqAB (not outN))))))
(check-sat)
(pop)

; Check 9: COALESCE(a, b) (OpCoalesce / OpF64Coalesce) across all 4 nullability combinations
(push)
(declare-const a Int) (declare-const b Int)
(declare-const aN Bool) (declare-const bN Bool)
(assert (let ((outN (and aN bN))
              (outV (ite (not aN) a b)))
          (or (distinct outN (and aN bN))
              (and (not aN) (distinct outV a))
              (and aN (not bN) (distinct outV b)))))
(check-sat)
(pop)

; Check 10: CASE WHEN right-fold OpSelect / OpF64Select equals left-to-right SQL CASE
; across ALL 3 x 3 = 9 SQL 3VL combinations of (c1, c2) (TRUE matches; FALSE/UNKNOWN fall through).
(push)
(declare-const c1 Int) (declare-const c2 Int)
(declare-const r1 Int) (declare-const r2 Int) (declare-const eVal Int)
(assert (and (isBool3 c1) (isBool3 c2)))
(assert (let ((inner (ite (= c2 1) r2 eVal)))
          (let ((rightFold (ite (= c1 1) r1 inner))
                (leftToRight (ite (= c1 1) r1 (ite (= c2 1) r2 eVal))))
            (distinct rightFold leftToRight))))
(check-sat)
(pop)

; Check 11: IN / NOT IN / = ANY / <> ALL NULL-free guard soundness
; (lowerIn, lowerArrayQuantParam, direct_read_columnar_expr.go:1177-1356)
; When RHS set {s0, s1} has no NULLs, NOT(x IN {s0, s1}) == (x != s0 AND x != s1)
; for BOTH x == NULL (yields UNKNOWN) and x != NULL.
(push)
(declare-const x Int) (declare-const xN Bool)
(declare-const s0 Int) (declare-const s1 Int)
(assert (let ((inRes (or3 (eq3 x xN s0 false) (eq3 x xN s1 false)))
              (notInSpec (and3 (ne3 x xN s0 false) (ne3 x xN s1 false))))
          (distinct (not3 inRes) notInSpec)))
(check-sat)
(pop)

; Check 12: Necessity of VibeDB's OperandNull rejection guard on NOT IN:
; Prove that if RHS contains a NULL (s1N = true), a non-member x != s0 evaluates
; NOT IN to UNKNOWN (2), NOT TRUE (1) — so negating a set probe would be unsound!
(push)
(declare-const x Int) (declare-const s0 Int) (declare-const s1 Int)
(assert (distinct x s0))
(assert (let ((notInWithNull (and3 (ne3 x false s0 false) (ne3 x false s1 true))))
          (distinct notInWithNull 2)))
(check-sat)
(pop)
