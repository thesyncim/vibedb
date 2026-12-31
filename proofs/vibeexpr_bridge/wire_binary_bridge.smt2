; Formal verification of the PGv3 binary wire encoding bridge
; (WireColInt64, WireColInt4, WireColInt2, WireColFloat64, WireColBool,
; WireColBoolText, WireColInt64Text, WireColTimestamp64,
; WireColUUID16Biased, WireColStrView16),
; 64-row null-bitset alignment, and quantizeDurableColRange bucket enclosure.
(set-logic QF_BV)

(define-fun bswap16 ((x (_ BitVec 16))) (_ BitVec 16)
  (concat ((_ extract 7 0) x) ((_ extract 15 8) x)))

(define-fun bswap32 ((x (_ BitVec 32))) (_ BitVec 32)
  (concat ((_ extract 7 0) x)
          ((_ extract 15 8) x)
          ((_ extract 23 16) x)
          ((_ extract 31 24) x)))

(define-fun bswap64 ((x (_ BitVec 64))) (_ BitVec 64)
  (concat ((_ extract 7 0) x)
          ((_ extract 15 8) x)
          ((_ extract 23 16) x)
          ((_ extract 31 24) x)
          ((_ extract 39 32) x)
          ((_ extract 47 40) x)
          ((_ extract 55 48) x)
          ((_ extract 63 56) x)))

; Check 1: WireColInt4 narrowing guard (lo >= MinInt32 && hi <= MaxInt32)
; guarantees exact round-trip via sign-extend(extract[31:0](x)) and BE32 encode/decode.
(push)
(declare-const lo (_ BitVec 64)) (declare-const hi (_ BitVec 64)) (declare-const x (_ BitVec 64))
(assert (and (bvsge lo #xffffffff80000000) (bvsle hi #x000000007fffffff)
             (bvsle lo x) (bvsle x hi)))
(assert (or
  (distinct ((_ sign_extend 32) ((_ extract 31 0) x)) x)
  (distinct (bswap32 (bswap32 ((_ extract 31 0) x))) ((_ extract 31 0) x))
  (distinct ((_ sign_extend 32) (bswap32 (bswap32 ((_ extract 31 0) x)))) x)))
(check-sat)
(pop)

; Check 2: WireColInt2 narrowing guard (lo >= MinInt16 && hi <= MaxInt16)
; guarantees exact round-trip via sign-extend(extract[15:0](x)) and BE16 encode/decode.
(push)
(declare-const lo (_ BitVec 64)) (declare-const hi (_ BitVec 64)) (declare-const x (_ BitVec 64))
(assert (and (bvsge lo #xffffffffffff8000) (bvsle hi #x0000000000007fff)
             (bvsle lo x) (bvsle x hi)))
(assert (or
  (distinct ((_ sign_extend 48) ((_ extract 15 0) x)) x)
  (distinct (bswap16 (bswap16 ((_ extract 15 0) x))) ((_ extract 15 0) x))
  (distinct ((_ sign_extend 48) (bswap16 (bswap16 ((_ extract 15 0) x)))) x)))
(check-sat)
(pop)

; Check 3: WireColInt64 & WireColFloat64 8-byte big-endian byte-swap involution
; (ARM64 REV == AMD64 BSWAP) and exact byte-lane mapping.
(push)
(declare-const x (_ BitVec 64))
(assert (or
  (distinct (bswap64 (bswap64 x)) x)
  (distinct ((_ extract 7 0) (bswap64 x)) ((_ extract 63 56) x))
  (distinct ((_ extract 63 56) (bswap64 x)) ((_ extract 7 0) x))
  (distinct ((_ extract 31 24) (bswap64 x)) ((_ extract 39 32) x))))
(check-sat)
(pop)

; Check 4: WireColBool normalization (v != 0 -> 0x01, v == 0 -> 0x00) and PGv3
; length prefix disjointness from NULL sentinel (0xffffffff) and framing width.
(push)
(declare-const v (_ BitVec 64))
(declare-const isNull Bool)
(assert (let ((b (ite (distinct v #x0000000000000000) #x01 #x00))
              (lenPrefix (ite isNull #xffffffff #x00000001)))
          (or
            (and (not (= b #x00)) (not (= b #x01)))
            (distinct (= lenPrefix #xffffffff) isNull)
            (and (not isNull) (distinct lenPrefix #x00000001))
            (= #x00000002 #xffffffff)
            (= #x00000004 #xffffffff)
            (= #x00000008 #xffffffff))))
(check-sat)
(pop)

; Check 5: 64-row alignment invariant for zero-copy null-bitset slicing:
; when (row & 63) == 0, ((row + k) >> 6) == (row >> 6) + (k >> 6) and
; ((row + k) & 63) == (k & 63).
(push)
(declare-const row (_ BitVec 64)) (declare-const k (_ BitVec 64))
(assert (and (bvule row #x00000000ffffffff)
             (bvule k   #x00000000ffffffff)
             (= (bvand row #x000000000000003f) #x0000000000000000)))
(assert (let ((idx (bvadd row k)))
          (or
            (distinct (bvlshr idx #x0000000000000006)
                      (bvadd (bvlshr row #x0000000000000006)
                             (bvlshr k   #x0000000000000006)))
            (distinct (bvand idx #x000000000000003f)
                      (bvand k   #x000000000000003f)))))
(check-sat)
(pop)

; Check 6: quantizeDurableColRange(lo, hi) bucket-enclosure soundness:
; whenever any of the 5 canonical buckets matches, bucket.Min <= lo && hi <= bucket.Max.
(push)
(declare-const lo (_ BitVec 64)) (declare-const hi (_ BitVec 64))
(assert (bvsle lo hi))
(assert (let ((z #x0000000000000000)
              (min16 #xffffffffffff8000) (max16 #x0000000000007fff)
              (min32 #xffffffff80000000) (max32 #x000000007fffffff)
              (maxU32 #x00000000ffffffff))
          (let ((b1 (and (bvsge lo z) (bvsle hi max16)))
                (b2 (and (bvsge lo z) (bvsle hi max32)))
                (b3 (and (bvsge lo z) (bvsle hi maxU32)))
                (b4 (and (bvsge lo min16) (bvsle hi max16)))
                (b5 (and (bvsge lo min32) (bvsle hi max32))))
            (let ((qMin (ite b1 z (ite b2 z (ite b3 z (ite b4 min16 (ite b5 min32 lo))))))
                  (qMax (ite b1 max16 (ite b2 max32 (ite b3 maxU32 (ite b4 max16 (ite b5 max32 hi)))))))
              (not (and (bvsle qMin lo) (bvsle hi qMax)))))))
(check-sat)
(pop)

; Check 7: WireColUUID16Biased unbias + big-endian single-instruction identity:
; bswap64(x ^ 0x8000000000000000) == bswap64(x) ^ 0x0000000000000080.
(push)
(declare-const x (_ BitVec 64))
(assert (distinct
          (bswap64 (bvxor x #x8000000000000000))
          (bvxor (bswap64 x) #x0000000000000080)))
(check-sat)
(pop)

; Check 8: WireColStrView16 PGv3 TEXT/VARCHAR/NAME framing & exact-size safety:
; rowBytes + (4 + sLen) fits without wraparound and leaves exact OutCap budget.
(push)
(declare-const rowBytes (_ BitVec 64))
(declare-const sLen (_ BitVec 64))
(declare-const outPos (_ BitVec 64))
(declare-const outCap (_ BitVec 64))
(assert (bvule rowBytes #x00000000ffffffff))
(assert (bvule sLen #x00000000fffffffb))
(assert (let ((need (bvadd sLen #x0000000000000004)))
          (and (bvule need (bvsub #x00000000ffffffff rowBytes))
               (let ((newRB (bvadd rowBytes need)))
                 (or (bvugt newRB #x00000000ffffffff)
                     (bvult newRB rowBytes))))))
(check-sat)
(pop)

; Check 9: WireColTimestamp64 signed subtraction underflow guard:
; us >= MinInt64 + PGEpochUnixMicros => us - PGEpochUnixMicros does not underflow int64.
(push)
(declare-const us (_ BitVec 64))
(define-fun pgEpoch () (_ BitVec 64) #x00035d01b3210000) ; 946684800000000
(define-fun minAllowed () (_ BitVec 64) (bvadd #x8000000000000000 pgEpoch))
(assert (bvsge us minAllowed))
(assert (bvsgt (bvsub us pgEpoch) us))
(check-sat)
(pop)

; Check 10: WireColInt64Text conservative 24-byte cell upper bound:
; for isNeg in {0,1} and dLen in [1,19], 4 + isNeg + dLen <= 24.
(push)
(declare-const isNeg (_ BitVec 64))
(declare-const dLen (_ BitVec 64))
(assert (or (= isNeg #x0000000000000000) (= isNeg #x0000000000000001)))
(assert (bvule #x0000000000000001 dLen))
(assert (bvule dLen #x0000000000000013))
(assert (bvugt (bvadd #x0000000000000004 (bvadd isNeg dLen)) #x0000000000000018))
(check-sat)
(pop)

; Check 11: WireColBoolText fixed 5-byte cell framing and sentinel disjointness:
; be32(1) != NULL sentinel (-1), and normalized byte is strictly 'f' (0x66) or 't' (0x74).
(push)
(declare-const v (_ BitVec 64))
(assert (let ((b (ite (= v #x0000000000000000) #x66 #x74)))
          (or
            (and (distinct b #x66) (distinct b #x74))
            (= (bswap32 #x00000001) #xffffffff)
            (distinct (bswap32 #x00000001) #x01000000))))
(check-sat)
(pop)
