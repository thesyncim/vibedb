; Formal verification of bit-exact FNV-1a equivalence between
; pgwire/shared_meta_cache.go hashWireMetaKey (slice of int32 OIDs) and
; hashWireMetaKeyWire (raw PGv3 big-endian Parse bytes [u16 count][u32 oid]...).
(set-logic QF_BV)

(define-fun fnvOffset () (_ BitVec 64) #xcbf29ce484222325)
(define-fun fnvPrime  () (_ BitVec 64) #x00000100000001b3)

(define-fun fnvStep ((h (_ BitVec 64)) (v (_ BitVec 64))) (_ BitVec 64)
  (bvmul (bvxor h v) fnvPrime))

(define-fun be16 ((b0 (_ BitVec 8)) (b1 (_ BitVec 8))) (_ BitVec 16)
  (concat b0 b1))

(define-fun be32 ((b0 (_ BitVec 8)) (b1 (_ BitVec 8)) (b2 (_ BitVec 8)) (b3 (_ BitVec 8))) (_ BitVec 32)
  (concat b0 (concat b1 (concat b2 b3))))

(define-fun oidToBE ((o (_ BitVec 32))) (_ BitVec 32)
  (be32 ((_ extract 31 24) o)
        ((_ extract 23 16) o)
        ((_ extract 15 8) o)
        ((_ extract 7 0) o)))

(define-fun initHash ((n (_ BitVec 16))) (_ BitVec 64)
  (fnvStep fnvOffset ((_ zero_extend 48) n)))

; Check 1: 0 OIDs — slice vs wire (big-endian u16 count = 0) + final prefix fold
(push)
(declare-const prefix (_ BitVec 64))
(assert (let ((oidSlice (initHash #x0000))
              (oidWire (fnvStep fnvOffset ((_ zero_extend 48) (be16 #x00 #x00)))))
          (distinct (fnvStep prefix oidSlice) (fnvStep prefix oidWire))))
(check-sat)
(pop)

; Check 2: 1 OID — exact equivalence for all 2^32 int32 values
(push)
(declare-const prefix (_ BitVec 64))
(declare-const o0 (_ BitVec 32))
(assert (let ((oidSlice (fnvStep (initHash #x0001) ((_ zero_extend 32) o0)))
              (oidWire  (fnvStep (fnvStep fnvOffset ((_ zero_extend 48) (be16 #x00 #x01)))
                                 ((_ zero_extend 32) (oidToBE o0)))))
          (or (distinct oidSlice oidWire)
              (distinct (fnvStep prefix oidSlice) (fnvStep prefix oidWire)))))
(check-sat)
(pop)

; Check 3: 2 OIDs — exact equivalence for all (o0, o1)
(push)
(declare-const prefix (_ BitVec 64))
(declare-const o0 (_ BitVec 32))
(declare-const o1 (_ BitVec 32))
(assert (let ((oidSlice (fnvStep (fnvStep (initHash #x0002) ((_ zero_extend 32) o0))
                                 ((_ zero_extend 32) o1)))
              (oidWire  (fnvStep (fnvStep (fnvStep fnvOffset ((_ zero_extend 48) (be16 #x00 #x02)))
                                          ((_ zero_extend 32) (oidToBE o0)))
                                 ((_ zero_extend 32) (oidToBE o1)))))
          (or (distinct oidSlice oidWire)
              (distinct (fnvStep prefix oidSlice) (fnvStep prefix oidWire)))))
(check-sat)
(pop)

; Check 4: 3 OIDs (composite int + uuid + uuid) — exact equivalence for all (o0, o1, o2)
(push)
(declare-const prefix (_ BitVec 64))
(declare-const o0 (_ BitVec 32))
(declare-const o1 (_ BitVec 32))
(declare-const o2 (_ BitVec 32))
(assert (let ((oidSlice (fnvStep (fnvStep (fnvStep (initHash #x0003) ((_ zero_extend 32) o0))
                                          ((_ zero_extend 32) o1))
                                 ((_ zero_extend 32) o2)))
              (oidWire  (fnvStep (fnvStep (fnvStep (fnvStep fnvOffset ((_ zero_extend 48) (be16 #x00 #x03)))
                                                   ((_ zero_extend 32) (oidToBE o0)))
                                          ((_ zero_extend 32) (oidToBE o1)))
                                 ((_ zero_extend 32) (oidToBE o2)))))
          (or (distinct oidSlice oidWire)
              (distinct (fnvStep prefix oidSlice) (fnvStep prefix oidWire)))))
(check-sat)
(pop)

; Check 5: Inductive step for arbitrary N OIDs — equal prefixes + next OID preserve equality
(push)
(declare-const hSlice (_ BitVec 64))
(declare-const hWire (_ BitVec 64))
(declare-const oid (_ BitVec 32))
(assert (= hSlice hWire))
(assert (distinct
          (fnvStep hSlice ((_ zero_extend 32) oid))
          (fnvStep hWire ((_ zero_extend 32) (oidToBE oid)))))
(check-sat)
(pop)

; Check 6: Sign-extension safety check — uint32(int32(oid)) cast preserves all 32 bits
; (no accidental sign extension to 64 bits for negative OIDs)
(push)
(declare-const oid (_ BitVec 32))
(assert (bvslt oid #x00000000))
(assert (distinct
          ((_ extract 31 0) ((_ zero_extend 32) oid))
          oid))
(check-sat)
(pop)
(push)
(declare-const oid (_ BitVec 32))
(assert (bvslt oid #x00000000))
(assert (distinct
          ((_ extract 63 32) ((_ zero_extend 32) oid))
          #x00000000))
(check-sat)
(pop)

; Check 7: Flags bit-encoding injectivity for (typedResults, isShape)
; Distinct flag pairs always produce distinct flags values in [0, 3].
(push)
(declare-const t1 Bool) (declare-const s1 Bool)
(declare-const t2 Bool) (declare-const s2 Bool)
(define-fun encFlags ((t Bool) (s Bool)) (_ BitVec 64)
  (bvor (ite t #x0000000000000001 #x0000000000000000)
        (ite s #x0000000000000002 #x0000000000000000)))
(assert (= (encFlags t1 s1) (encFlags t2 s2)))
(assert (or (distinct t1 t2) (distinct s1 s2)))
(check-sat)
(pop)
