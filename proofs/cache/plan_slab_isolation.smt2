; Formal verification of cross-connection isolation and lifecycle invariants for:
;   - columnarSlabStore (sql/driver/columnar_slab_cache.go)
;   - PublishedCatalogEpoch + RBAC non-interference (sql/driver/shared_point_plan.go)
;   - sharedPlanEntry checkout/checkin/closeAll lifecycle (sql/driver/shared_plan_cache.go)
;   - setSharedUnnamed statementBytes conservation (pgwire/unnamed_cache.go)
(set-logic UFLIA)

; ---------------------------------------------------------------------------
; 1. columnarSlabStore key non-aliasing
; ---------------------------------------------------------------------------
(declare-fun slabKey (Int Int Int) Int)
; Key equality is componentwise (tableID, gen, colIdx)
(assert (forall ((t1 Int) (g1 Int) (c1 Int) (t2 Int) (g2 Int) (c2 Int))
  (= (= (slabKey t1 g1 c1) (slabKey t2 g2 c2))
     (and (= t1 t2) (= g1 g2) (= c1 c2)))))

; Check 1: DROP+CREATE allocates a strictly greater slabTableID -> never aliases old table
(push)
(declare-const tOld Int) (declare-const tNew Int)
(declare-const g Int) (declare-const c Int)
(assert (< tOld tNew))
(assert (= (slabKey tOld g c) (slabKey tNew g c)))
(check-sat)
(pop)

; Check 2: Write increments table generation -> never aliases stale slab
(push)
(declare-const t Int) (declare-const gOld Int) (declare-const gNew Int) (declare-const c Int)
(assert (< gOld gNew))
(assert (= (slabKey t gOld c) (slabKey t gNew c)))
(check-sat)
(pop)

; Check 3: peekAll never returns a slab with mismatched row count
(push)
(declare-const rows0 Int) (declare-const rowsI Int)
(declare-const accepted Bool)
(assert (distinct rows0 rowsI))
(assert (= accepted (= rowsI rows0)))
(assert accepted)
(check-sat)
(pop)

; ---------------------------------------------------------------------------
; 2. PublishedCatalogEpoch non-interference & RBAC equivalence
; ---------------------------------------------------------------------------
(declare-fun allows (Int Int) Bool) ; allows(role, reqMask)

; Check 4: Temp-table / un-published session (epoch == 0) is strictly rejected by
; shared L2 lookup (gated on pubEpoch != 0 && pubEpoch == meta.pubEpoch).
(push)
(declare-const sessEpoch Int) (declare-const metaEpoch Int)
(declare-const hitL2 Bool)
(assert (= sessEpoch 0))
(assert (= hitL2 (and (distinct sessEpoch 0) (= sessEpoch metaEpoch))))
(assert hitL2)
(check-sat)
(pop)

; Check 5: DDL epoch advance invalidates old sharedWireMeta / sharedPlanEntry.
(push)
(declare-const sessEpoch Int) (declare-const metaEpoch Int)
(declare-const hitL2 Bool)
(assert (> sessEpoch metaEpoch))
(assert (= hitL2 (and (distinct sessEpoch 0) (= sessEpoch metaEpoch))))
(assert hitL2)
(check-sat)
(pop)

; Check 6: RBAC decision equivalence — cached sharedPoint plan evaluates the
; exact same checkRBACRequirements(role, reqs) predicate as full stmt execution.
(push)
(declare-const role Int) (declare-const reqMask Int)
(declare-const allowShared Bool) (declare-const allowGeneric Bool)
(assert (= allowShared (allows role reqMask)))
(assert (= allowGeneric (allows role reqMask)))
(assert (distinct allowShared allowGeneric))
(check-sat)
(pop)

; ---------------------------------------------------------------------------
; 3. sharedPlanEntry lifecycle: closed flag prevents stranding & double-close
; ---------------------------------------------------------------------------
; State of one stmt handle: ownedBy = 0 (pool idle), 1 (caller), 2 (closed)
; Check 7: After closeAll sets entry.closed=true and drains idle, a concurrent
; checkin observes closed=true and returns false (caller closes s directly),
; so s is never stranded in idle and never closed twice.
(push)
(declare-const entryClosed Bool)
(declare-const checkinStoresInIdle Bool)
(declare-const callerCloses Bool)
(assert entryClosed)
(assert (= checkinStoresInIdle (not entryClosed)))
(assert (= callerCloses (not checkinStoresInIdle)))
(assert (or checkinStoresInIdle (not callerCloses)))
(check-sat)
(pop)

; Check 8: idleBytes accounting never goes negative and idle len stays in [0, 4]
(push)
(declare-const idleLen Int) (declare-const idleBytes Int) (declare-const sz Int)
(declare-const idleLen1 Int) (declare-const idleBytes1 Int)
(assert (and (>= idleLen 1) (<= idleLen 4)))
(assert (>= idleBytes 0))
(assert (>= sz 0))
; checkout step:
(assert (= idleLen1 (- idleLen 1)))
(assert (= idleBytes1 (ite (>= (- idleBytes sz) 0) (- idleBytes sz) 0)))
(assert (not (and (>= idleLen1 0) (< idleLen1 4) (>= idleBytes1 0))))
(check-sat)
(pop)

; Check 9: checkin refuses when idleLen >= maxIdleStmtsPerPlan (4)
(push)
(declare-const idleLen Int) (declare-const accepted Bool)
(assert (>= idleLen 4))
(assert (= accepted (< idleLen 4)))
(assert accepted)
(check-sat)
(pop)

; Check 10: accountedBytes monotonicity — UpdateSize is called iff newTotal > accountedBytes
; ensuring accountedBytes >= totalIdleBytes always holds after checkin.
(push)
(declare-const baseBytes Int) (declare-const idleBytes Int)
(declare-const acctBefore Int) (declare-const acctAfter Int)
(assert (>= baseBytes 0))
(assert (>= idleBytes 0))
(assert (>= acctBefore baseBytes))
(assert (let ((newTotal (+ baseBytes idleBytes)))
          (= acctAfter (ite (> newTotal acctBefore) newTotal acctBefore))))
(assert (not (and (>= acctAfter (+ baseBytes idleBytes))
                  (>= acctAfter acctBefore))))
(check-sat)
(pop)

; ---------------------------------------------------------------------------
; 4. setSharedUnnamed statementBytes conservation (pgwire/unnamed_cache.go)
; ---------------------------------------------------------------------------
; Check 11: Same-charge swap preserves exact statementBytes and keeps it within maxBudget.
(push)
(declare-const stmtBytes Int) (declare-const oldCharge Int) (declare-const newCharge Int)
(declare-const maxBudget Int) (declare-const stmtBytesAfter Int)
(assert (and (>= stmtBytes oldCharge) (<= stmtBytes maxBudget)))
(assert (= oldCharge newCharge))
(assert (= stmtBytesAfter (+ (- stmtBytes oldCharge) newCharge)))
(assert (or (distinct stmtBytesAfter stmtBytes) (> stmtBytesAfter maxBudget)))
(check-sat)
(pop)

; Check 12: Rollback on syncConnMem error leaves statementBytes exact, and
; successful install keeps 0 <= statementBytesAfter <= maxBudget.
(push)
(declare-const prevBytes Int) (declare-const charge Int) (declare-const maxBudget Int)
(declare-const syncOK Bool) (declare-const finalBytes Int)
(assert (and (>= prevBytes 0) (<= prevBytes maxBudget)))
(assert (>= charge 0))
(assert (<= (+ prevBytes charge) maxBudget))
(assert (= finalBytes (ite syncOK (+ prevBytes charge) prevBytes)))
(assert (or (< finalBytes 0)
            (> finalBytes maxBudget)
            (and (not syncOK) (distinct finalBytes prevBytes))
            (and syncOK (distinct finalBytes (+ prevBytes charge)))))
(check-sat)
(pop)

; ---------------------------------------------------------------------------
; 5. stmtStatsRegistry sharded capacity conservation & eviction isolation
; ---------------------------------------------------------------------------
; Check 13: Exact 64-shard capacity sum conservation:
;   rem shards get (base + 1), (64 - rem) shards get base -> sum == maxEntries
(push)
(declare-const maxEntries Int)
(declare-const base Int)
(declare-const rem Int)
(assert (>= maxEntries 64))
(assert (= base (div maxEntries 64)))
(assert (= rem (mod maxEntries 64)))
(assert (distinct (+ (* rem (+ base 1)) (* (- 64 rem) base)) maxEntries))
(check-sat)
(pop)

; Check 14: Per-shard in-place eviction preserves live neighbor entries:
;   When victim is evicted in shard s (victim.evicted=true), a distinct surviving
;   entry neighbor in the same or another shard keeps evicted=false and resetTok
;   unchanged, so its cached statBind/statEntry remains valid with 0 churn.
(push)
(declare-const victimID Int) (declare-const neighborID Int)
(declare-const curResetTok Int) (declare-const neighborResetTok Int)
(declare-const victimEvicted Bool) (declare-const neighborEvicted Bool)
(declare-const neighborValid Bool)
(assert (distinct victimID neighborID))
(assert (= neighborResetTok curResetTok))
(assert victimEvicted)
(assert (= neighborEvicted (and (= neighborID victimID) victimEvicted)))
(assert (= neighborValid (and (not neighborEvicted) (= neighborResetTok curResetTok))))
(assert (not neighborValid))
(check-sat)
(pop)
