# Issue 12: Quick Reference Guide

## The Problem (In One Picture)

```
CURRENT (BROKEN) APPROACH:
─────────────────────────

immediate-stats reads:
  1. cnt = queue.size()           ← Read 1 (not atomic)
  2. completed = get()            ← Read 2 (not atomic)
  3. enqueued = get()             ← Read 3 (not atomic)
  
  Result: (enqueued - completed) - cnt

RACE WINDOW:
Between read 1 and reads 2-3, queue changes:
  - take!() removes item        → cnt becomes smaller
  - mark-complete!() runs       → completed becomes larger
  
OUTCOME: (larger - larger) - smaller = NEGATIVE ✗
```

## The Solution (In One Picture)

```
NEW (FIXED) APPROACH:
────────────────────

Track in-progress directly:

take!()           →  in-progress++  (item leaves queue)
mark-complete!()  →  in-progress--  (work finished)
mark-retry!()     →  in-progress--  (work requeued)

immediate-stats:
  Result: in-progress.get()  ← Single atomic read ✓

NO RACE WINDOW - ALWAYS CORRECT
```

## Code Changes: At a Glance

### Change 1: initial-stats (Add counter)
```clojure
{:enqueued (AtomicLong. count)
 :retried  (AtomicLong. 0)
 :completed (AtomicLong. 0)
 :in-progress (AtomicLong. 0)}  ; ← NEW
```

### Change 2: immediate-stats (Read counter, not formula)
```clojure
; BEFORE:
(defn- immediate-stats [^LinkedBlockingQueue q {:keys [enqueued retried completed]}]
  (let [cnt (.size q)
        completed (.get ^AtomicLong completed)
        enqueued (.get ^AtomicLong enqueued)]
    {:enqueued enqueued
     :retried (.get ^AtomicLong retried)
     :completed completed
     :in-progress (- (- enqueued completed) cnt)}))

; AFTER:
(defn- immediate-stats [^LinkedBlockingQueue q {:keys [enqueued retried completed in-progress]}]
  {:enqueued (.get ^AtomicLong enqueued)
   :retried (.get ^AtomicLong retried)
   :completed (.get ^AtomicLong completed)
   :in-progress (.get ^AtomicLong in-progress)})
```

### Change 3: take! (Increment on dequeue)
```clojure
(status! t :in-progress)
(populate-stats! q-name)                    ; ← NEW
(let [^AtomicLong counter (get-in @queue-name->stats [q-name :in-progress])]
  (.incrementAndGet counter))               ; ← NEW
```

### Change 4: mark-complete! (Decrement on completion)
```clojure
(let [^AtomicLong completed-counter (get-in @queue-name->stats [q-name :completed])
      ^AtomicLong in-progress-counter (get-in @queue-name->stats [q-name :in-progress])]
  (.incrementAndGet completed-counter)
  (.decrementAndGet in-progress-counter))   ; ← NEW
```

### Change 5: mark-retry! (Decrement on retry)
```clojure
(let [^AtomicLong retry-counter (get-in @queue-name->stats [q-name :retried])
      ^AtomicLong in-progress-counter (get-in @queue-name->stats [q-name :in-progress])]
  (.incrementAndGet retry-counter)
  (.decrementAndGet in-progress-counter))   ; ← NEW
```

## Why This Works

| Aspect | Old (Broken) | New (Fixed) |
|--------|--------------|------------|
| **Reads** | 3 non-atomic reads | 1 atomic read |
| **Race Window** | Between read 1 and 2-3 | None |
| **Formula** | Computed (error-prone) | Direct counter |
| **Complexity** | High (reconciles 3 values) | Low (single counter) |
| **Correctness** | Can go negative | Always >= 0 |
| **Performance** | Reads queue size (O(n)) | Only atomic operations |

## Implementation Steps

1. ✏️ Add `:in-progress` to `initial-stats`
2. ✏️ Update `immediate-stats` formula
3. ✏️ Add increment to `take!`
4. ✏️ Add decrement to `mark-complete!`
5. ✏️ Add decrement to `mark-retry!`
6. 🧪 Run existing tests
7. 🧪 Add race condition regression tests
8. ✅ Done!

## Test This Works

After implementing, verify with this concurrency test:

```clojure
(let [q (queue-manager ...)
      pq (make-queue q :test)
      _ (put! q :test {:data "test"} 10000)]
  
  ; Concurrent take and complete
  (let [results (atom [])]
    (dotimes [i 50]
      (future
        (when-let [task (take! q :test 100 nil)]
          (swap! results conj (stats q))
          (mark-complete! q :test))))
    
    ; Check results
    (let [in-progress-values (map :in-progress @results)]
      (assert (every? #(>= % 0) in-progress-values)
              "in-progress should never be negative!")
      (println "✓ All in-progress values were non-negative" in-progress-values))))
```

## Files to Edit

- `/home/sean/oss/durable-queue/src/clj_commons/durable_queue.clj`
  - Line 407-410: `initial-stats`
  - Line 412-419: `immediate-stats`
  - Line 643-647: `mark-retry!`
  - Line 649-653: `mark-complete!`
  - Line 668-695: `take!`

- `/home/sean/oss/durable-queue/test/clj_commons/durable_queue_test.clj`
  - Add new tests for in-progress counter

## Expected Result

```
Before: {:enqueued 10, :completed 5, :in-progress -2}  ✗ WRONG
After:  {:enqueued 10, :completed 5, :in-progress 3}   ✓ CORRECT
         (10 - 5 - 2 items still in queue = 3 in progress)
```

## Questions?

- **Q: What about restart/recovery?**
  A: in-progress is not persisted (like old computed value). It resets to 0 on restart, same as before.

- **Q: Does this change the public API?**
  A: No. The `stats()` function still returns the same keys. The in-progress value is now direct instead of computed, but the meaning is identical.

- **Q: What if mark-complete! is called twice?**
  A: in-progress would go negative. This is a user error (should only mark once). It's protected by the same contract as before.

- **Q: Can multiple queues interfere?**
  A: No. Each queue has its own stats map with its own counters.

---

**Next Steps:** See [issue12-implementation-plan.md](./issue12-implementation-plan.md) for detailed implementation guide with line-by-line changes.
