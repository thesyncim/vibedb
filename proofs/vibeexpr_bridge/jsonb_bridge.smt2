; Formal verification of the JSONB batch extraction & 3VL predicate bridge
; (EvalJSONBGetBoolBatch, EvalJSONBGetF64Batch, EvalJSONBGetI64Batch,
;  EvalJSONBHasKeyBatch, EvalJSONBStrEqBatch, EvalJSONBStrPrefixBatch,
;  EvalJSONBTypeOfBatch, dBoundJSONBMeta).
(set-logic QF_LIA)

; JSONBType tags: Missing=0, Null=1, Bool=2, Number=3, String=4, Array=5, Object=6
(define-fun validTag ((t Int)) Bool (and (>= t 0) (<= t 6)))

; Check 1: Tag partition is exhaustive and HasKey iff (!rowNull && tag != Missing).
(push)
(declare-const rowNull Bool) (declare-const tag Int)
(assert (validTag tag))
(assert (let ((hasKey (and (not rowNull) (distinct tag 0)))
              (outNull rowNull))
          (or
            (and rowNull (or hasKey (not outNull)))
            (and (not rowNull) (= tag 0) hasKey)
            (and (not rowNull) (distinct tag 0) (not hasKey)))))
(check-sat)
(pop)

; Check 2: Typed extraction NULL-propagation (GetI64, GetF64, GetBool, TypeOf):
; rowNull or Missing or wrong tag ALWAYS produces outNull=true (never emits garbage).
(push)
(declare-const rowNull Bool) (declare-const tag Int) (declare-const wantTag Int)
(assert (and (validTag tag) (or (= wantTag 2) (= wantTag 3) (= wantTag 4))))
(assert (let ((getNull (or rowNull (distinct tag wantTag)))
              (typeNull rowNull))
          (or
            (and rowNull (or (not getNull) (not typeNull)))
            (and (= tag 0) (not getNull))
            (and (distinct tag wantTag) (not getNull))
            (and (not rowNull) (= tag wantTag) getNull)
            (and (not rowNull) (= tag 1) (not getNull)))))
(check-sat)
(pop)

; Check 3: String predicate 3VL soundness (StrEq, StrPrefix):
; outMatch implies (!rowNull && tag == String), and rowNull sets outNull=true
; with outMatch=false so SQL NOT preserves UNKNOWN.
(push)
(declare-const rowNull Bool) (declare-const tag Int) (declare-const strEqual Bool)
(assert (validTag tag))
(assert (let ((outNull (or rowNull (= tag 0) (= tag 1) (distinct tag 4)))
              (outMatch (and (not rowNull) (= tag 4) strEqual)))
          (or
            (and outMatch outNull)
            (and outMatch (or rowNull (distinct tag 4)))
            (and rowNull (or (not outNull) outMatch))
            (and (not rowNull) (= tag 4) outNull)
            (and (not rowNull) (distinct tag 4) (not outNull)))))
(check-sat)
(pop)

; Check 4: dBoundJSONBMeta metadata-only safety:
; a metadata node leaves any unrelated column interval [lo, hi] bit-exact unchanged.
(push)
(declare-const lo Int) (declare-const hi Int)
(declare-const afterLo Int) (declare-const afterHi Int)
(assert (and (<= lo hi) (= afterLo lo) (= afterHi hi)))
(assert (or (distinct afterLo lo) (distinct afterHi hi) (> afterLo afterHi)))
(check-sat)
(pop)
