(ns clj-commons.durable-queue-test
  (:require
   [clj-commons.durable-queue :as dq]
   [clojure.java.io :as io]
   [clojure.test :refer [deftest is testing]]
   [criterium.core :as c]))

(defn clear-tmp-directory []
  (doseq [f (->> (#'clj-commons.durable-queue/directory->queue-name->slab-files "/tmp")
              vals
              (apply concat))]
    (.delete (io/file f))))

(deftest test-basic-put-take
  (clear-tmp-directory)
  (let [q (dq/queues "/tmp" {:slab-size 1024})
        tasks (range 1e4)]
    (doseq [t tasks]
      (dq/put! q :foo t))
    (is (= tasks (map deref (dq/immediate-task-seq q :foo))))))

(deftest test-partial-slab-writes
  (clear-tmp-directory)
  (dotimes [i 10]
    (dq/put! (dq/queues "/tmp") :foo i))
  (is (= (range 10) (map deref (dq/immediate-task-seq (dq/queues "/tmp") :foo)))))

(deftest test-retry
  (clear-tmp-directory)
  (with-open [^java.io.Closeable q (dq/queues "/tmp")]

    (doseq [t (range 10)]
      (dq/put! q :foo t))

    (let [tasks' (dq/immediate-task-seq q :foo)]
      (is (= (range 10) (map deref tasks')))
      (doseq [t (take 5 tasks')]
        (dq/complete! t))
      (doseq [t (range 10 15)]
        (dq/put! q :foo t))))

  ;; create a new manager, which will mark all in-progress tasks as incomplete
  (with-open [^java.io.Closeable q (dq/queues "/tmp")]
    (let [tasks' (dq/immediate-task-seq q :foo)]
      (is (= (range 5 15) (map deref tasks')))
      (doseq [t (take 5 tasks')]
        (dq/complete! t))))

  (with-open [^java.io.Closeable q (dq/queues "/tmp")]
    (let [tasks' (dq/immediate-task-seq q :foo)]
      (is (= (range 10 15) (map deref tasks')))
      (doseq [t (range 15 20)]
        (dq/put! q :foo t))))

  (let [q (dq/queues "/tmp" {:complete? even?})]
    (is (= (remove even? (range 10 20)) (map deref (dq/immediate-task-seq q :foo))))))

;;;

(deftest ^:benchmark benchmark-put-take
  (clear-tmp-directory)

  (println "\n\n-- sync both")
  (let [q (dq/queues "/tmp" {:fsync-put? true, :fsync-take? true})]
    (c/quick-bench
      (do
        (dq/put! q :foo 1)
        (dq/complete! (dq/take! q :foo)))))

  (println "\n\n-- sync take")
  (let [q (dq/queues "/tmp" {:fsync-put? false, :fsync-take? true})]
    (c/quick-bench
      (do
        (dq/put! q :foo 1)
        (dq/complete! (dq/take! q :foo)))))

  (println "\n\n-- sync put")
  (let [q (dq/queues "/tmp" {:fsync-put? true, :fsync-take? false})]
    (c/quick-bench
      (do
        (dq/put! q :foo 1)
        (dq/complete! (dq/take! q :foo)))))

  (println "\n\n-- sync every 10 writes")
  (let [q (dq/queues "/tmp" {:fsync-put? false, :fsync-threshold 10})]
    (c/quick-bench
      (do
        (dq/put! q :foo 1)
        (dq/complete! (dq/take! q :foo)))))

  (println "\n\n-- sync every 100 writes")
  (let [q (dq/queues "/tmp" {:fsync-put? false, :fsync-threshold 100})]
    (c/quick-bench
      (do
        (dq/put! q :foo 1)
        (dq/complete! (dq/take! q :foo)))))

  (println "\n\n-- sync every 100ms")
  (let [q (dq/queues "/tmp" {:fsync-put? false, :fsync-interval 100})]
    (c/quick-bench
      (do
        (dq/put! q :foo 1)
        (dq/complete! (dq/take! q :foo)))))

  (println "\n\n-- sync neither")
  (let [q (dq/queues "/tmp" {:fsync-put? false, :fsync-take? false})]
    (c/quick-bench
      (do
        (dq/put! q :foo 1)
        (dq/complete! (dq/take! q :foo))))))

;;;

(deftest ^:stress stress-queue-size
  (clear-tmp-directory)

  (with-open [^java.io.Closeable q (dq/queues "/tmp")]
    (let [ary (byte-array 1e6)]
      (dotimes [i 1e6]
        (aset ary i (byte (rand-int 127))))
      (dotimes [_ 1e5]
        (dq/put! q :stress ary))))

  (with-open [^java.io.Closeable q (dq/queues "/tmp" {:complete? (constantly false)})]
    (let [s (doall (dq/immediate-task-seq q :stress))]
      (doseq [t s]
        (dq/retry! t)))
    (let [s (dq/immediate-task-seq q :stress)]
      (doseq [t s]
        (dq/complete! t))))

  (clear-tmp-directory))

;; Issue 12: In-progress statistics tests

(deftest test-in-progress-starts-at-zero
  (testing "In-progress counter starts at 0 when first item taken"
    (clear-tmp-directory)
    (let [q (dq/queues "/tmp")]
      (dq/put! q :test "item1")
      (let [stats-before-take (get (dq/stats q) "test")]
        (is (= 1 (:enqueued stats-before-take)))
        (is (zero? (:in-progress stats-before-take))))
      (let [_ (dq/take! q :test)
            stats-after-take (get (dq/stats q) "test")]
        (is (= 1 (:in-progress stats-after-take)))))))

(deftest test-in-progress-increments-on-take
  (testing "In-progress increments when items are taken from queue"
    (clear-tmp-directory)
    (let [q (dq/queues "/tmp")]
      (dq/put! q :test "item1")
      (dq/put! q :test "item2")
      (dq/take! q :test)
      (let [stats-1 (get (dq/stats q) "test")]
        (is (= 1 (:in-progress stats-1)))
        (is (= 2 (:enqueued stats-1))))
      (dq/take! q :test)
      (let [stats-2 (get (dq/stats q) "test")]
        (is (= 2 (:in-progress stats-2)))
        (is (= 2 (:enqueued stats-2)))))))

(deftest test-in-progress-decrements-on-complete
  (testing "In-progress decrements when task is marked complete"
    (clear-tmp-directory)
    (let [q (dq/queues "/tmp")]
      (dq/put! q :test "item1")
      (dq/put! q :test "item2")
      (let [task1 (dq/take! q :test)
            task2 (dq/take! q :test)
            stats-in-progress (get (dq/stats q) "test")]
        (is (= 2 (:in-progress stats-in-progress)))
        (dq/complete! task1)
        (let [stats-1-done (get (dq/stats q) "test")]
          (is (= 1 (:in-progress stats-1-done)))
          (is (= 1 (:completed stats-1-done))))
        (dq/complete! task2)
        (let [stats-2-done (get (dq/stats q) "test")]
          (is (zero? (:in-progress stats-2-done)))
          (is (= 2 (:completed stats-2-done))))))))

(deftest test-in-progress-decrements-on-retry
  (testing "In-progress decrements when task is marked for retry"
    (clear-tmp-directory)
    (let [q (dq/queues "/tmp")]
      (dq/put! q :test "item1")
      (let [task (dq/take! q :test)
            stats-in-progress (get (dq/stats q) "test")]
        (is (= 1 (:in-progress stats-in-progress)))
        (is (zero? (:retried stats-in-progress)))
        (dq/retry! task)
        (let [stats-after (get (dq/stats q) "test")]
          (is (zero? (:in-progress stats-after)))
          (is (= 1 (:retried stats-after))))))))

(deftest test-in-progress-many
  (testing "In-progress stays positive when processing many tasks"
    (clear-tmp-directory)
    (let [q (dq/queues "/tmp")
          num-items 100]
      (dotimes [i num-items]
        (dq/put! q :stress-queue (str "item" i)))
      (let [task-atom (atom [])]
        (dotimes [_ num-items]
          (let [task (dq/take! q :stress-queue)]
            (swap! task-atom conj task)
            (when-let [stats (get (dq/stats q) "stress-queue")]
              (is (>= (:in-progress stats) 0)))))
        (doseq [i (range (count @task-atom))]
          (let [task (nth @task-atom i)]
            (if (even? i)
              (dq/complete! task)
              (dq/retry! task))))
        (when-let [final-stats (get (dq/stats q) "stress-queue")]
          (is (>= (:in-progress final-stats) 0))
          (is (= num-items (:enqueued final-stats))))))))

(deftest test-in-progress-concurrent
  (testing "In-progress stays positive under concurrent processing"
    (clear-tmp-directory)
    (let [q (dq/queues "/tmp")
          num-items 100]
      (dotimes [i num-items]
        (dq/put! q :stress-queue (str "item" i)))
      (let [futs1 (atom [])
            futs2 (atom [])
            stats-maps (atom [])
            task-atom (atom [])]
        (dotimes [i num-items]
          (swap! futs1 conj
                 (future
                   (Thread/sleep (long (rand-int 100)))
                   (let [task (dq/take! q :stress-queue)]
                     (swap! task-atom conj task)
                     (swap! stats-maps conj (get (dq/stats q) "stress_queue"))
                     (swap! futs2 conj
                            (future
                              (Thread/sleep (long (rand-int 100)))
                              (if (even? i)
                                (dq/complete! task)
                                (dq/retry! task))
                              (swap! stats-maps conj (get (dq/stats q) "stress_queue"))))))))
        (println "Completing takes...")
        (doseq [f @futs1] (deref f))
        (println "...and completing tasks...")
        (doseq [f @futs2] (deref f))
        (println "...checking stats...")
        (doseq [s @stats-maps]
          (is (>= (:in-progress s) 0))
          (is (= num-items (:enqueued s))))))))
