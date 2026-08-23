(ns konserve-lmdb.compliance-test
  "Runs konserve's standard compliance test against LMDBStore."
  (:require [clojure.test :refer [deftest use-fixtures]]
            [konserve.compliance-test :refer [compliance-test
                                              conditional-write-compliance-test]]
            [konserve.core :as k]
            [clojure.test :refer [is testing]]
            [konserve-lmdb.store :as s])
  (:import [java.io File]
           [java.util UUID]))

(def ^:dynamic *test-store* nil)

(defn delete-dir [^File dir]
  (when (.exists dir)
    (doseq [f (.listFiles dir)]
      (.delete f))
    (.delete dir)))

(defn with-store [f]
  (let [path (str "/tmp/konserve-lmdb-compliance-" (UUID/randomUUID))]
    (try
      (let [store (s/connect-store path)]
        (binding [*test-store* store]
          (f)))
      (finally
        (delete-dir (File. path))))))

(use-fixtures :each with-store)

(deftest lmdb-compliance-test
  (compliance-test *test-store*))

(deftest lmdb-conditional-write-test
  (testing "the `:expected-revision` contract.

            This store implements `PEDNKeyValueStore` directly rather than sitting
            on konserve's default backing, so everything the contract exercises —
            the comparison, `-revision`, and the `:with-revision?` result shapes —
            is its own to provide rather than inherited."
    (is (= :machine (k/conditional-write-domain *test-store*))
        "LMDB serialises write transactions across processes on this host")
    (conditional-write-compliance-test *test-store*)))

(deftest lmdb-concurrent-fenced-counter-test
  (testing "concurrent increments converge and none is lost.

            The contract alone cannot establish this: single-threaded, a check
            inside the write transaction and a check outside it look identical.
            Measured on three other backends, the contract still passed with the
            storage-level comparison removed."
    (let [store *test-store*
          threads 4 per-thread 12
          expected (* threads per-thread)
          conflicts (atom 0)
          unexpected (atom [])]
      (k/assoc-in store [:counter] 0 {:sync? true})
      (let [fs (doall
                (for [_ (range threads)]
                  (future
                    (dotimes [_ per-thread]
                      (loop [tries 0]
                        (let [rev (k/revision store :counter {:sync? true})
                              r (try (k/update-in store [:counter] (fnil inc 0)
                                                  {:sync? true :expected-revision rev})
                                     ::ok
                                     (catch Exception e (or (:type (ex-data e)) ::other)))]
                          (cond
                            (= ::ok r) :done
                            (= :konserve/revision-mismatch r)
                            (do (swap! conflicts inc)
                                (if (< tries 1000)
                                  (recur (inc tries))
                                  (swap! unexpected conj :retries-exhausted)))
                            :else (swap! unexpected conj r))))))))]
        (doseq [f fs] @f))
      (is (empty? @unexpected) (str "unexpected failures: " (pr-str @unexpected)))
      (is (= expected (k/get-in store [:counter] nil {:sync? true}))
          "every increment must survive")
      (is (pos? @conflicts)
          (str "the threads must actually have contended (" @conflicts "); "
               "a run with none shows the fence held but not that it was needed")))))

(defn- run-worker
  "Run one worker in its own JVM on THIS JVM's classpath, so it starts without
   resolving dependencies again. Returns its parsed result."
  [& args]
  (let [p (-> (ProcessBuilder. (into ["java" "-cp" (System/getProperty "java.class.path")
                                      "clojure.main" "-m" "konserve-lmdb.xproc-worker"]
                                     args))
              (.redirectErrorStream true)
              (.start))
        out (slurp (.getInputStream p))]
    (.waitFor p)
    (read-string (last (remove clojure.string/blank? (clojure.string/split-lines out))))))

(deftest ^:slow lmdb-cross-process-fence-test
  (testing "a fenced write from ANOTHER PROCESS is rejected once the revision moved.

            This is the only test that can establish the `:machine` claim, and it
            exists because nothing in one JVM can: konserve's `go-locked`
            serialises every thread sharing a store instance, and LMDB forbids
            opening one environment twice in a process. Moving the revision check
            outside the write transaction leaves the in-process concurrency test
            entirely green.

            Sequenced rather than raced, deliberately. A counter would prove
            nothing here — LMDB's `-update-in` reads and writes inside ONE write
            transaction, so increments never collide whether fenced or not. What
            the fence actually promises is that a write derived from a revision
            that has since MOVED is refused, so that is what is asserted."
    (let [path (str "/tmp/konserve-lmdb-xfence-" (UUID/randomUUID))]
      (.mkdirs (File. path))
      (try
        (let [store (s/connect-store path)
              _ (k/assoc-in store [:k] :initial {:sync? true})
              stale (k/revision store :k {:sync? true})]
          (is (some? stale))
          ;; Another process moves it.
          (let [moved (run-worker "move" path)]
            (is (:moved moved))
            (is (not= stale (:revision moved)) "the revision must have moved"))
          ;; A third process fences on the revision this one read before that.
          (is (= {:outcome :konserve/revision-mismatch}
                 (run-worker "fence" path (pr-str stale)))
              "a write derived from the superseded revision must be refused")
          ;; And the current revision is still accepted, so the rejection above is
          ;; about staleness and not about cross-process writes failing generally.
          (let [current (k/revision (s/connect-store path) :k {:sync? true})]
            (is (= {:outcome :accepted}
                   (run-worker "fence" path (pr-str current))))))
        (finally (delete-dir (File. path)))))))
