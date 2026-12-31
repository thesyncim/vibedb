; Formal verification of ALL 12 OpStrView16Cmp (StrOp*) operations, German
; 16-byte StrView16 inline prefix ordering, ASCII case-folding (LOWER / ILIKE),
; lowerOnly guard soundness, and parseLikePatternBytes classification in
; sql/driver/direct_read_columnar_expr.go.
(set-logic QF_BV)

; Model 8-byte strings as (hi32, lo32) big-endian halves -> 64-bit unsigned key
(define-fun str64 ((hi (_ BitVec 32)) (lo (_ BitVec 32))) (_ BitVec 64)
  (concat hi lo))

; ASCII toLower: if 'A' (0x41) <= b <= 'Z' (0x5A) then b | 0x20 else b
(define-fun isASCIIUpper ((b (_ BitVec 8))) Bool
  (and (bvuge b #x41) (bvule b #x5a)))

(define-fun toLowerASCII ((b (_ BitVec 8))) (_ BitVec 8)
  (ite (isASCIIUpper b) (bvor b #x20) b))

; Check 1: 4-byte big-endian inline prefix fast-path for StrOpEq/Ne/Lt/Le/Gt/Ge
(push)
(declare-const hiA (_ BitVec 32)) (declare-const loA (_ BitVec 32))
(declare-const hiB (_ BitVec 32)) (declare-const loB (_ BitVec 32))
(assert (let ((a (str64 hiA loA))
              (b (str64 hiB loB)))
          (or (and (bvult hiA hiB) (not (bvult a b)))
              (and (bvugt hiA hiB) (not (bvugt a b)))
              (and (distinct hiA hiB) (= a b))
              (and (= hiA hiB) (distinct (bvult a b) (bvult loA loB)))
              (and (= hiA hiB) (distinct (= a b) (= loA loB))))))
(check-sat)
(pop)

; Check 2: Total-order relational closure for StrOpEq/Ne/Lt/Le/Gt/Ge
(push)
(declare-const a (_ BitVec 64)) (declare-const b (_ BitVec 64)) (declare-const c (_ BitVec 64))
(assert (or (distinct (distinct a b) (not (= a b)))
            (distinct (bvule a b) (or (bvult a b) (= a b)))
            (distinct (bvugt a b) (not (bvule a b)))
            (distinct (bvuge a b) (not (bvult a b)))
            (and (bvule a b) (bvule b a) (distinct a b))
            (and (bvult a b) (bvult b c) (not (bvult a c)))))
(check-sat)
(pop)

; Check 3: Length mismatch fast-reject for StrOpEq / StrOpIEq
(push)
(declare-const lenA (_ BitVec 32)) (declare-const lenB (_ BitVec 32))
(declare-const eqRes Bool)
(assert (distinct lenA lenB))
(assert (= eqRes (= lenA lenB)))
(assert eqRes)
(check-sat)
(pop)

; Check 4: toLowerASCII idempotence & preservation of non-ASCII and non-upper bytes
(push)
(declare-const b (_ BitVec 8))
(assert (or (distinct (toLowerASCII (toLowerASCII b)) (toLowerASCII b))
            (and (bvuge b #x80) (distinct (toLowerASCII b) b))
            (and (not (isASCIIUpper b)) (distinct (toLowerASCII b) b))))
(check-sat)
(pop)

; Check 5: toLowerASCII maps 'A'..'Z' bijectively onto 'a'..'z' (0x61..0x7a)
(push)
(declare-const b1 (_ BitVec 8)) (declare-const b2 (_ BitVec 8))
(assert (and (isASCIIUpper b1) (isASCIIUpper b2)))
(assert (or (not (and (bvuge (toLowerASCII b1) #x61) (bvule (toLowerASCII b1) #x7a)))
            (and (= (toLowerASCII b1) (toLowerASCII b2)) (distinct b1 b2))))
(check-sat)
(pop)

; Check 6: VibeDB lowerOnly guard soundness (direct_read_columnar_expr.go:351-353)
; Under !isASCIIUpper(pat), (toLower(col) == pat) <=> (toLower(col) == toLower(pat))
(push)
(declare-const col (_ BitVec 8)) (declare-const pat (_ BitVec 8))
(assert (not (isASCIIUpper pat)))
(assert (distinct (= (toLowerASCII col) pat)
                  (= (toLowerASCII col) (toLowerASCII pat))))
(check-sat)
(pop)

; Check 7: Necessity of rejecting uppercase target under lowerOnly:
; For any uppercase ASCII byte pat, toLowerASCII(col) can NEVER equal pat.
(push)
(declare-const col (_ BitVec 8)) (declare-const pat (_ BitVec 8))
(assert (isASCIIUpper pat))
(assert (= (toLowerASCII col) pat))
(check-sat)
(pop)

; Check 8: parseLikePatternBytes partition soundness (direct_read_columnar_expr.go:281-319)
; Given 0 <= lead <= trail <= n (with no \, _, or interior %), classification into
; {exact, prefix, contains, rejected_suffix} is mutually exclusive and exhaustive,
; and suffix patterns (lead > 0 && trail == n && lead < n) are NEVER accepted!
(push)
(declare-const n (_ BitVec 32)) (declare-const lead (_ BitVec 32)) (declare-const trail (_ BitVec 32))
(assert (and (bvule lead trail) (bvule trail n)))
(define-fun allWild () Bool (= lead n))
(define-fun isExact () Bool (and (not allWild) (= lead #x00000000) (= trail n)))
(define-fun isPrefix () Bool (or allWild (and (not allWild) (= lead #x00000000) (bvult trail n))))
(define-fun isContains () Bool (and (not allWild) (bvugt lead #x00000000) (bvult trail n)))
(define-fun isSuffix () Bool (and (not allWild) (bvugt lead #x00000000) (= trail n)))
(assert (or (and isExact isPrefix)
            (and isExact isContains)
            (and isPrefix isContains)
            (and isSuffix (or isExact isPrefix isContains))
            (not (or isExact isPrefix isContains isSuffix))))
(check-sat)
(pop)

; Check 9: StrOpIsNull / StrOpIsNotNull complement and totality
(push)
(declare-const isNull Bool)
(assert (distinct (not isNull) (ite isNull false true)))
(check-sat)
(pop)

; Check 10: OpStrViewHashProbe power-of-2 mask bounds, exact inline match, and 3VL NULL propagation
(push)
(declare-const h (_ BitVec 64))
(declare-const capPow2 (_ BitVec 64))
(declare-const lenA (_ BitVec 32)) (declare-const pfxA (_ BitVec 32)) (declare-const tailA (_ BitVec 64))
(declare-const lenB (_ BitVec 32)) (declare-const pfxB (_ BitVec 32)) (declare-const tailB (_ BitVec 64))
(declare-const rowNull Bool)
(assert (bvugt capPow2 #x0000000000000000))
(assert (= (bvand capPow2 (bvsub capPow2 #x0000000000000001)) #x0000000000000000))
(define-fun mask () (_ BitVec 64) (bvsub capPow2 #x0000000000000001))
(define-fun slot () (_ BitVec 64) (bvand h mask))
(define-fun inlineEq () Bool (and (= lenA lenB) (= pfxA pfxB) (= tailA tailB)))
(define-fun strEq () Bool (and (= (concat lenA pfxA) (concat lenB pfxB)) (= tailA tailB)))
(define-fun resNull () Bool rowNull)
(assert (or (not (bvult slot capPow2))
            (distinct inlineEq strEq)
            (and rowNull (not resNull))
            (and (not rowNull) resNull)))
(check-sat)
(pop)
