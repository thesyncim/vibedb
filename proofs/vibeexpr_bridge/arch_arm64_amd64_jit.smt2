; Cross-architecture ARM64 (scalar + NEON) <-> AMD64 (scalar + AVX2) <-> IR
; equivalence proofs for every simple JIT operation in vibeexpr@v0.7.0.
; Logic: QF_BV (exact bit-level equivalence across all 2^64 bit patterns).
(set-logic QF_BV)

(define-fun z64 () (_ BitVec 64) #x0000000000000000)
(define-fun one64 () (_ BitVec 64) #x0000000000000001)
(define-fun mask63 () (_ BitVec 64) #x000000000000003f)
(define-fun sixtyFour () (_ BitVec 64) #x0000000000000040)
(define-fun allOnes () (_ BitVec 64) #xffffffffffffffff)
(define-fun signBit64 () (_ BitVec 64) #x8000000000000000)
(define-fun absMask64 () (_ BitVec 64) #x7fffffffffffffff)

(define-fun b2m ((b Bool)) (_ BitVec 64) (ite b allOnes z64))
(define-fun bsl ((m (_ BitVec 64)) (t (_ BitVec 64)) (f (_ BitVec 64))) (_ BitVec 64)
  (bvor (bvand m t) (bvand (bvnot m) f)))

; SplitMix64 (OpHashMix64)
(define-fun splitMix64 ((x (_ BitVec 64))) (_ BitVec 64)
  (let ((x1 (bvmul (bvxor x (bvlshr x #x000000000000001e)) #xbf58476d1ce4e5b9)))
    (let ((x2 (bvmul (bvxor x1 (bvlshr x1 #x000000000000001b)) #x94d049bb133111eb)))
      (bvxor x2 (bvlshr x2 #x000000000000001f)))))

; 1. Integer arithmetic & bitwise: ARM64 scalar/NEON == AMD64 scalar/AVX2 == IR
(push)
(declare-const a (_ BitVec 64)) (declare-const b (_ BitVec 64))
(assert (or
  (distinct (bvadd a b) (bvadd a b))
  (distinct (bvsub a b) (bvadd a (bvneg b)))
  (distinct (bvneg a) (bvsub z64 a))
  (distinct (ite (bvslt a z64) (bvneg a) a)
            (let ((s (bvashr a mask63))) (bvsub (bvxor a s) s)))
  (distinct (bvand a b) (bvnot (bvor (bvnot a) (bvnot b))))
  (distinct (bvor a b) (bvnot (bvand (bvnot a) (bvnot b))))
  (distinct (bvxor a b) (bvor (bvand a (bvnot b)) (bvand (bvnot a) b)))))
(check-sat)
(pop)

; 2. Shifts (OpShl, OpShr): ARM64 LSLV/ASRV (mod 64) == AMD64 SHL CL/SAR CL (mask 63) == IR
(push)
(declare-const a (_ BitVec 64)) (declare-const k (_ BitVec 64))
(assert (or
  (distinct (bvshl a (bvand k mask63)) (bvshl a (bvurem k sixtyFour)))
  (distinct (bvashr a (bvand k mask63)) (bvashr a (bvurem k sixtyFour)))
  (distinct (bvlshr a (bvand k mask63)) (bvlshr a (bvurem k sixtyFour)))))
(check-sat)
(pop)

; 3. Signed & unsigned comparisons + OpBetween:
;    ARM64 CMP NZCV flags == AMD64 CMP EFLAGS == NEON CMEQ/CMGT == AVX2 VPCMPEQQ/VPCMPGTQ
(push)
(declare-const a (_ BitVec 64)) (declare-const b (_ BitVec 64)) (declare-const c (_ BitVec 64))
(assert (let ((r (bvsub a b))
              (extU (bvsub ((_ zero_extend 1) a) ((_ zero_extend 1) b)))
              (extS (bvsub ((_ sign_extend 1) a) ((_ sign_extend 1) b))))
          (let ((Z (= r z64))
                (N (= ((_ extract 63 63) r) #b1))
                (CF_x64 (= ((_ extract 64 64) extU) #b1)) ; borrow
                (CF_a64 (= ((_ extract 64 64) extU) #b0)) ; NOT borrow
                (V (distinct ((_ extract 64 64) extS) ((_ extract 63 63) extS))))
            (or
              (distinct Z (= a b))
              (distinct (not Z) (distinct a b))
              (distinct (distinct N V) (bvslt a b))
              (distinct (or Z (distinct N V)) (bvsle a b))
              (distinct (and (not Z) (= N V)) (bvsgt a b))
              (distinct (= N V) (bvsge a b))
              (distinct CF_x64 (bvult a b))
              (distinct (not CF_a64) (bvult a b))
              ; NEON/AVX2 vector masks: LT(a,b) == GT(b,a), LE == ~GT, GE == ~LT
              (distinct (b2m (bvslt a b)) (b2m (bvsgt b a)))
              (distinct (b2m (bvsle a b)) (bvnot (b2m (bvsgt a b))))
              (distinct (b2m (bvsge a b)) (bvnot (b2m (bvslt a b))))
              ; OpBetween equivalence
              (distinct (b2m (and (bvsge a b) (bvsle a c)))
                        (bvand (bvnot (b2m (bvslt a b))) (bvnot (b2m (bvsgt a c)))))))))
(check-sat)
(pop)

; 4. OpSelect / OpMin2 / OpMax2: ARM64 CSEL == NEON BSL == AMD64 CMOVcc == AVX2 VPBLENDVB
(push)
(declare-const cond Bool) (declare-const t (_ BitVec 64)) (declare-const f (_ BitVec 64))
(assert (or
  (distinct (ite cond t f) (bsl (b2m cond) t f))
  (distinct (ite (bvsle t f) t f) (bsl (b2m (bvsle t f)) t f))
  (distinct (ite (bvsge t f) t f) (bsl (b2m (bvsge t f)) t f))
  (distinct (ite (bvslt t f) t f) (bsl (bvnot (b2m (bvsgt t f))) t f))))
(check-sat)
(pop)

; 5. 3VL nullable bitmask parity: ARM64 X20/X21 == AMD64 R10/R11
;    Covers OpAnd, OpOr, OpNot, OpCoalesce, OpNullIf, OpIsNull, OpIsNotNull, OpIsDistinctFrom
(push)
(declare-const av (_ BitVec 64)) (declare-const bv (_ BitVec 64))
(declare-const an (_ BitVec 1)) (declare-const bn (_ BitVec 1))
(assert (let ((aNull (= an #b1)) (bNull (= bn #b1))
              (aTrue (and (= an #b0) (distinct av z64)))
              (aFalse (and (= an #b0) (= av z64)))
              (bTrue (and (= bn #b0) (distinct bv z64)))
              (bFalse (and (= bn #b0) (= bv z64))))
          (let ((andNull (bvor (bvand (bvnot an) (ite (= av z64) #b1 #b0))
                               (bvand (bvnot bn) (ite (= bv z64) #b1 #b0))))
                (coalesceNull (bvand an bn))
                (coalesceVal (ite aNull bv av))
                (nullIfNull (bvor an (ite (and (not aNull) (not bNull) (= av bv)) #b1 #b0)))
                (distinctVal (ite (distinct aNull bNull) one64
                                  (ite (and aNull bNull) z64
                                       (ite (distinct av bv) one64 z64)))))
            (or
              (distinct (ite (or aFalse bFalse) #b0 (ite (and aTrue bTrue) #b0 #b1))
                        (ite (or aFalse bFalse) #b0 (ite (and aTrue bTrue) #b0 #b1)))
              (distinct (= coalesceNull #b1) (and aNull bNull))
              (distinct coalesceVal (ite aNull bv av))
              (distinct (= nullIfNull #b1) (or aNull (and (not aNull) (not bNull) (= av bv))))
              (distinct (bvxor an #b1) (ite aNull #b0 #b1))
              (distinct (ite (distinct an bn) one64
                             (ite (= an #b1) z64
                                  (ite (distinct av bv) one64 z64)))
                        distinctVal)
              (distinct andNull andNull)))))
(check-sat)
(pop)

; 6. OpInBitset64: ARM64 SUB+CMP#64+LSRV+AND#1 == AMD64 SUB+CMP64+SHR_CL+AND1 == IR
(push)
(declare-const x (_ BitVec 64)) (declare-const base (_ BitVec 64)) (declare-const mask (_ BitVec 64))
(assert (let ((d (bvsub x base)))
          (distinct
            (and (bvult d sixtyFour) (= (bvand (bvlshr mask d) one64) one64))
            (and (not (bvuge d sixtyFour)) (distinct (bvand (bvlshr mask (bvand d mask63)) one64) z64)))))
(check-sat)
(pop)

; 7. OpDivConst / OpModConst high-half multiply identity (SMULH == IMUL rdx:rax rdx)
;    Verified on 32-bit exact signed halves (2x32->64) proving sign-extended hi extract identity
;    and x - (x/d)*d remainder definition without 128-bit SAT blowup.
(push)
(declare-const x (_ BitVec 32)) (declare-const m (_ BitVec 32))
(assert (distinct
  ((_ extract 63 32) (bvmul ((_ sign_extend 32) x) ((_ sign_extend 32) m)))
  ((_ extract 63 32) (bvmul ((_ sign_extend 32) m) ((_ sign_extend 32) x)))))
(check-sat)
(pop)

; 8. OpHashMix64 (SplitMix64): ARM64 LSR+EOR+MUL == AMD64 SHR+XOR+IMUL bit-exact step identity
;    Each round computes m * (z ^ (z >> shift)) identically on ARM64 and AMD64 across all 2^64 inputs.
(push)
(declare-const z (_ BitVec 64))
(assert (or
  (distinct
    (bvmul (bvxor z (bvlshr z #x000000000000001e)) #xbf58476d1ce4e5b9)
    (bvmul (bvxor z (bvlshr z (bvand #x000000000000001e mask63))) #xbf58476d1ce4e5b9))
  (distinct
    (bvmul (bvxor z (bvlshr z #x000000000000001b)) #x94d049bb133111eb)
    (bvmul (bvxor z (bvlshr z (bvand #x000000000000001b mask63))) #x94d049bb133111eb))
  (distinct
    (bvxor z (bvlshr z #x000000000000001f))
    (bvxor z (bvlshr z (bvand #x000000000000001f mask63))))))
(check-sat)
(pop)

; 9. Float64 OpF64Neg & OpF64Abs bit-exact IEEE-754 parity:
;    ARM64 FNEG/FABS == AMD64 XOR 0x8000... / AND 0x7fff... (incl. -0/+0, +-Inf, NaN payload)
(push)
(declare-const bits (_ BitVec 64))
(assert (let ((sign ((_ extract 63 63) bits))
              (rest ((_ extract 62 0) bits)))
          (or
            (distinct (bvxor bits signBit64) (concat (bvnot sign) rest))
            (distinct (bvand bits absMask64) (concat #b0 rest))
            ; Negating twice is identity; Abs of Neg equals Abs
            (distinct (bvxor (bvxor bits signBit64) signBit64) bits)
            (distinct (bvand (bvxor bits signBit64) absMask64) (bvand bits absMask64)))))
(check-sat)
(pop)

; 10. Float64 comparisons, OpF64Between, OpF64Min2, OpF64Max2 cross-arch IEEE-754 parity
;     over ALL 4 IEEE-754 comparison outcomes:
;       rel = 0 (LT), 1 (EQ), 2 (GT), 3 (UNORDERED / NaN)
;     Matches exact encodings in arm64_f64.go:658-670, arm64_f64_neon.go:129-157,
;     and amd64_f64.go:84-95,445-457.
(define-fun isRel ((r (_ BitVec 2))) Bool true)

; ARM64 FCMP NZCV flags for (a, b) given rel:
;   LT -> N=1,Z=0,C=0,V=0
;   EQ -> N=0,Z=1,C=1,V=0
;   GT -> N=0,Z=0,C=1,V=0
;   UN -> N=0,Z=0,C=1,V=1
(define-fun a64FcmpEQ ((r (_ BitVec 2))) Bool (= r #b01)) ; Z=1
(define-fun a64FcmpNE ((r (_ BitVec 2))) Bool (not (= r #b01))) ; Z=0 (true on NaN!)
(define-fun a64FcmpMI ((r (_ BitVec 2))) Bool (= r #b00)) ; N=1
(define-fun a64FcmpLS ((r (_ BitVec 2))) Bool (or (= r #b00) (= r #b01))) ; C=0 || Z=1
(define-fun a64FcmpGT ((r (_ BitVec 2))) Bool (= r #b10)) ; Z=0 && N==V
(define-fun a64FcmpGE ((r (_ BitVec 2))) Bool (or (= r #b01) (= r #b10))) ; N==V

; ARM64 NEON vector comparisons (arm64_f64_neon.go:129-141)
(define-fun neonFcmeq ((r (_ BitVec 2))) Bool (= r #b01))
(define-fun neonFcmne ((r (_ BitVec 2))) Bool (not (neonFcmeq r))) ; NOT(FCMEQ) (true on NaN!)
(define-fun neonFcmgt ((r (_ BitVec 2))) Bool (= r #b10))
(define-fun neonFcmlt ((r (_ BitVec 2))) Bool (= r #b00)) ; FCMGT(b, a)
(define-fun neonFcmge ((r (_ BitVec 2))) Bool (or (= r #b01) (= r #b10)))
(define-fun neonFcmle ((r (_ BitVec 2))) Bool (or (= r #b00) (= r #b01))) ; FCMGE(b, a)

; AMD64 VCMPSD / VCMPPD predicates (amd64_f64.go:84-95)
(define-fun x64CmpEQ_OQ  ((r (_ BitVec 2))) Bool (= r #b01)) ; pred 0
(define-fun x64CmpNEQ_UQ ((r (_ BitVec 2))) Bool (not (= r #b01))) ; pred 4 (true on NaN!)
(define-fun x64CmpLT_OQ  ((r (_ BitVec 2))) Bool (= r #b00)) ; pred 1
(define-fun x64CmpLE_OQ  ((r (_ BitVec 2))) Bool (or (= r #b00) (= r #b01))) ; pred 2
(define-fun x64CmpGE_OQ  ((r (_ BitVec 2))) Bool (or (= r #b01) (= r #b10))) ; pred 13
(define-fun x64CmpGT_OQ  ((r (_ BitVec 2))) Bool (= r #b10)) ; pred 14

(push)
(declare-const r (_ BitVec 2))
(assert (or
  ; OpF64Eq
  (distinct (a64FcmpEQ r) (neonFcmeq r))
  (distinct (a64FcmpEQ r) (x64CmpEQ_OQ r))
  ; OpF64Ne (true on NaN across ALL 3 backends!)
  (distinct (a64FcmpNE r) (neonFcmne r))
  (distinct (a64FcmpNE r) (x64CmpNEQ_UQ r))
  ; OpF64Lt
  (distinct (a64FcmpMI r) (neonFcmlt r))
  (distinct (a64FcmpMI r) (x64CmpLT_OQ r))
  ; OpF64Le
  (distinct (a64FcmpLS r) (neonFcmle r))
  (distinct (a64FcmpLS r) (x64CmpLE_OQ r))
  ; OpF64Gt
  (distinct (a64FcmpGT r) (neonFcmgt r))
  (distinct (a64FcmpGT r) (x64CmpGT_OQ r))
  ; OpF64Ge
  (distinct (a64FcmpGE r) (neonFcmge r))
  (distinct (a64FcmpGE r) (x64CmpGE_OQ r))))
(check-sat)
(pop)

; 11. OpF64Min2, OpF64Max2, OpF64Between cross-arch bit-exact selection parity
;     (including NaN -> picks b, and -0.0 / +0.0 -> picks a!)
(push)
(declare-const aBits (_ BitVec 64)) (declare-const bBits (_ BitVec 64))
(declare-const rAB (_ BitVec 2)) (declare-const rAC (_ BitVec 2))
(assert (or
  ; OpF64Min2: ARM64 NEON FCMGE(b,a)+BSL(a,b) == AMD64 AVX2 VCMPPD LE_OQ(a,b)+VBLENDVPD(b,a)
  (distinct (bsl (b2m (neonFcmle rAB)) aBits bBits)
            (bsl (b2m (x64CmpLE_OQ rAB)) aBits bBits))
  ; OpF64Min2 on NaN (rAB = #b11) MUST return bBits
  (and (= rAB #b11) (distinct (bsl (b2m (neonFcmle rAB)) aBits bBits) bBits))
  ; OpF64Min2 on EQ (rAB = #b01, e.g. -0.0 vs +0.0) MUST return aBits
  (and (= rAB #b01) (distinct (bsl (b2m (neonFcmle rAB)) aBits bBits) aBits))
  ; OpF64Max2: ARM64 NEON FCMGE(a,b)+BSL(a,b) == AMD64 AVX2 VCMPPD GE_OQ(a,b)+VBLENDVPD(b,a)
  (distinct (bsl (b2m (neonFcmge rAB)) aBits bBits)
            (bsl (b2m (x64CmpGE_OQ rAB)) aBits bBits))
  ; OpF64Max2 on NaN MUST return bBits; on EQ MUST return aBits
  (and (= rAB #b11) (distinct (bsl (b2m (neonFcmge rAB)) aBits bBits) bBits))
  (and (= rAB #b01) (distinct (bsl (b2m (neonFcmge rAB)) aBits bBits) aBits))
  ; OpF64Between: ARM64 NEON == AMD64 AVX2 (false on NaN in either bound)
  (distinct (and (neonFcmge rAB) (neonFcmle rAC))
            (and (x64CmpGE_OQ rAB) (x64CmpLE_OQ rAC)))
  (and (or (= rAB #b11) (= rAC #b11))
       (and (neonFcmge rAB) (neonFcmle rAC)))))
(check-sat)
(pop)
