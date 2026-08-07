(ns konserve-lmdb.versioned-test
  "Mode B: versions, tombstones, pins and GC."
  (:require [clojure.test :refer [deftest testing is]]
            [konserve.core :as k]
            [konserve-lmdb.store :as s]
            [konserve-lmdb.native :as n]
            [konserve-lmdb.keys :as kk]
            [konserve-lmdb.versioned :as v]
            [boring.core])
  (:import [java.io File]
           [java.util UUID]))

(defn- tmp-path [] (str "/tmp/klmdb-ver-" (UUID/randomUUID)))

(defn- delete-dir [^File dir]
  (when (.exists dir)
    (doseq [^File f (.listFiles dir)] (.delete f))
    (.delete dir)))

(defn- bs ^bytes [x] (.getBytes (pr-str x) "UTF-8"))
(defn- un [^bytes b] (when b (read-string (String. b "UTF-8"))))

(defmacro with-env [[sym] & body]
  `(let [path# (tmp-path)]
     (.mkdirs (File. ^String path#))
     (let [~sym (n/open-env path# {})]
       (try ~@body
            (finally (n/close-env ~sym) (delete-dir (File. path#)))))))

(defn- put! [env k val seq-no]
  (n/with-write-txn [txn env] (v/put-version! txn k (bs val) seq-no)))

(defn- del! [env k seq-no]
  (n/with-write-txn [txn env] (v/delete! txn k seq-no)))

;;; Reads

(deftest latest-returns-newest-version
  (with-env [env]
    (put! env "a" :v1 1)
    (put! env "a" :v2 5)
    (put! env "a" :v3 9)
    (is (= :v3 (un (second (v/latest env "a")))))))

(deftest latest-is-absent-for-unknown-key
  (testing "must not return the previous key's newest version -- the group
            bounds are what prevent a seek-then-step-back from leaking across"
    (with-env [env]
      (put! env "aaa" :a 1)
      (put! env "ccc" :c 2)
      (is (nil? (v/latest env "bbb")))
      (is (nil? (v/latest env "zzz")))
      (is (nil? (v/latest env "a"))))))

(deftest as-of-reads-the-past
  (with-env [env]
    (put! env "a" :v1 10)
    (put! env "a" :v2 20)
    (put! env "a" :v3 30)
    (is (= :v3 (un (second (v/as-of env "a" 30)))))
    (is (= :v2 (un (second (v/as-of env "a" 25)))))
    (is (= :v1 (un (second (v/as-of env "a" 10))))
        "a pin exactly AT a version must see it -- newest <= pin, not < pin")
    (is (nil? (v/as-of env "a" 9)) "before every version is absence")))

(deftest history-is-newest-first
  (with-env [env]
    (put! env "a" :v1 1)
    (put! env "a" :v2 2)
    (del! env "a" 3)
    (is (= [[3 nil] [2 :v2] [1 :v1]]
           (mapv (fn [[s vb]] [s (un vb)]) (v/history env "a"))))))

(deftest mode-a-entry-reads-as-oldest-version
  (testing "an A->B flip needs no migration: the slot-less entry is version
            -infinity and must be found by a versioned read"
    (with-env [env]
      (n/lmdb-put env (kk/store-key "a") (bs :pre-migration))
      (is (= :pre-migration (un (second (v/latest env "a")))))
      (put! env "a" :after 5)
      (is (= :after (un (second (v/latest env "a")))))
      (is (= :pre-migration (un (second (v/as-of env "a" 1))))))))

;;; Tombstones

(deftest delete-is-a-tombstone-not-a-removal
  (with-env [env]
    (put! env "a" :v1 1)
    (del! env "a" 2)
    (is (v/tombstone? (second (v/latest env "a"))) "newest is a tombstone")
    (is (= :v1 (un (second (v/as-of env "a" 1))))
        "a pin from before the delete still sees the value")))

;;; Pins

(deftest watermark-is-bounded-when-no-pin-is-live
  (testing "never +infinity: a pin taken while GC runs is at or above the
            current sequence, so bounding by it protects a pin the registry has
            not seen yet"
    (let [reg (v/pin-registry)]
      (is (= 100 (v/watermark reg 100)))
      (v/with-pin [_p reg 40]
        (is (= 40 (v/watermark reg 100))))
      (is (= 100 (v/watermark reg 100))))))

(deftest watermark-takes-the-minimum
  (let [reg (v/pin-registry)]
    (v/with-pin [_ reg 70]
      (v/with-pin [_ reg 30]
        (v/with-pin [_ reg 50]
          (is (= 30 (v/watermark reg 100))))))))

(deftest pin-is-released-on-exception
  (testing "a leaked pin stalls the watermark forever, and LMDB never returns
            space, so that is an unrecoverable disk commitment"
    (let [reg (v/pin-registry)]
      (is (thrown? Exception (v/with-pin [_ reg 5] (throw (Exception. "boom")))))
      (is (= 99 (v/watermark reg 99))))))

;;; GC

(deftest gc-collects-superseded-versions
  (with-env [env]
    (let [reg (v/pin-registry)]
      (dotimes [i 5] (put! env "a" (keyword (str "v" i)) (inc i)))
      (is (= 5 (count (v/history env "a"))))
      (let [r (v/gc! env reg 5)]
        (is (= 4 (:collected r))))
      (is (= [[5 :v4]] (mapv (fn [[s vb]] [s (un vb)]) (v/history env "a")))
          "only the newest survives")
      (is (= :v4 (un (second (v/latest env "a")))) "and it still reads"))))

(deftest gc-respects-a-live-pin
  (with-env [env]
    (let [reg (v/pin-registry)]
      (dotimes [i 5] (put! env "a" (keyword (str "v" i)) (inc i)))
      (v/with-pin [_ reg 3]
        (v/gc! env reg 5)
        (is (= :v2 (un (second (v/as-of env "a" 3))))
            "the pinned read must survive GC"))
      (is (= [5 4 3] (mapv first (v/history env "a")))
          "the anchor at the watermark is kept ALONG WITH everything newer;
           only versions strictly older than it are collected"))))

(deftest gc-keeps-nothing-when-no-version-is-below-the-watermark
  (testing "the tempting fallback -- keep the newest anyway -- turns a correct
            ABSENCE into a phantom read for a pin below every version"
    (with-env [env]
      (let [reg (v/pin-registry)]
        (put! env "a" :v1 10)
        (put! env "a" :v2 20)
        (v/with-pin [_ reg 5]
          (is (= 0 (:collected (v/gc! env reg 20))))
          (is (nil? (v/as-of env "a" 5))
              "a pin below every version saw absence and must keep seeing it"))))))

(deftest gc-removes-a-fully-tombstoned-group
  (with-env [env]
    (let [reg (v/pin-registry)]
      (put! env "a" :v1 1)
      (del! env "a" 2)
      (put! env "b" :keep 3)
      (v/gc! env reg 5)
      (is (empty? (v/history env "a")) "the whole group goes")
      (is (= :keep (un (second (v/latest env "b")))) "neighbours untouched"))))

(deftest gc-removes-the-mode-a-entry-with-the-group
  (testing "scoping the delete to the version prefix would leave the slot-less
            entry behind, and the deleted key would rise from the dead holding
            its pre-migration value"
    (with-env [env]
      (let [reg (v/pin-registry)]
        (n/lmdb-put env (kk/store-key "a") (bs :pre-migration))
        (del! env "a" 2)
        (v/gc! env reg 5)
        (is (nil? (v/latest env "a"))
            "the key must stay deleted, not resurrect as :pre-migration")))))

(deftest gc-does-not-merge-adjacent-groups
  (testing "group boundaries are derived by decoding, not by scanning for the
            first 0x00 -- a long's body bytes contain 0x00 and would truncate"
    (with-env [env]
      (let [reg (v/pin-registry)]
        (doseq [k [1 2 3 256 -1 "a" ["x" 1] ["x" 2]]]
          (put! env k :old 1)
          (put! env k :new 2))
        (v/gc! env reg 5)
        (doseq [k [1 2 3 256 -1 "a" ["x" 1] ["x" 2]]]
          (is (= :new (un (second (v/latest env k))))
              (str "newest survives for " (pr-str k)))
          (is (= 1 (count (v/history env k)))
              (str "exactly one version left for " (pr-str k))))))))

(deftest gc-is-idempotent
  (with-env [env]
    (let [reg (v/pin-registry)]
      (dotimes [i 4] (put! env "a" i (inc i)))
      (v/gc! env reg 4)
      (is (= 0 (:collected (v/gc! env reg 4))) "a second pass finds nothing")
      (is (= 1 (count (v/history env "a")))))))

(deftest gc-converges-rather-than-halving
  (testing "deleting at the cursor leaves every other entry behind, because
            mdb_cursor_del positions so a following MDB_NEXT skips one"
    (with-env [env]
      (let [reg (v/pin-registry)]
        (dotimes [i 50] (put! env "a" i (inc i)))
        (v/gc! env reg 50)
        (is (= 1 (count (v/history env "a")))
            "one pass must collect all 49, not 25 of them")))))

(deftest gc-leaves-the-reserved-space-alone
  (with-env [env]
    (let [reg (v/pin-registry)]
      (n/lmdb-put env s/format-marker-key (bs {:format-version 2}))
      (n/lmdb-put env s/sequence-key (byte-array 8))
      (put! env "a" :v1 1)
      (put! env "a" :v2 2)
      (v/gc! env reg 5)
      (is (some? (n/lmdb-get env s/format-marker-key)) "marker survives")
      (is (some? (n/lmdb-get env s/sequence-key)) "sequence counter survives"))))

;;; Wired through the konserve protocols

(defmacro with-vstore [[sym] & body]
  `(let [path# (tmp-path)
         ~sym (s/connect-store path# :versioned? true)]
     (try ~@body
          (finally (s/release-store ~sym) (delete-dir (File. path#))))))

(deftest versioned-store-behaves-like-a-store
  (testing "mode B still satisfies PEDNKeyValueStore -- newest-version-wins is
            a faithful implementation of a mutable document interface"
    (with-vstore [store]
      (is (true? (:versioned? store)))
      (k/assoc store :a 1 {:sync? true})
      (is (= 1 (k/get store :a nil {:sync? true})))
      (is (true? (k/exists? store :a {:sync? true})))
      (k/assoc store :a 2 {:sync? true})
      (is (= 2 (k/get store :a nil {:sync? true})) "newest version wins")
      (k/assoc store :b 3 {:sync? true})
      (is (= #{:a :b} (set (map :key (k/keys store {:sync? true}))))
          "-keys dedupes versions rather than listing each one"))))

(deftest assoc-appends-rather-than-overwrites
  (with-vstore [store]
    (dotimes [i 4] (k/assoc store :a i {:sync? true}))
    (is (= 3 (k/get store :a nil {:sync? true})))
    (is (= 4 (count (v/history (:env store) :a)))
        "every write left a version behind -- this is the bloat GC exists for")))

(deftest update-in-reads-the-newest-version
  (with-vstore [store]
    (k/assoc store :a {:n 1} {:sync? true})
    (k/update-in store [:a :n] inc {:sync? true})
    (k/update-in store [:a :n] inc {:sync? true})
    (is (= {:n 3} (k/get store :a nil {:sync? true}))
        "a read-modify-write must see the newest version, not the oldest")))

(deftest dissoc-tombstones-and-hides
  (with-vstore [store]
    (k/assoc store :a 1 {:sync? true})
    (k/dissoc store :a {:sync? true})
    (is (nil? (k/get store :a nil {:sync? true})) "reads as absent")
    (is (false? (k/exists? store :a {:sync? true})))
    (is (= [] (map :key (k/keys store {:sync? true})))
        "a tombstoned key must not be listed")
    (is (= 2 (count (v/history (:env store) :a)))
        "but the value is still there, for a pin taken before the delete")))

(deftest reassoc-after-dissoc-works
  (with-vstore [store]
    (k/assoc store :a 1 {:sync? true})
    (k/dissoc store :a {:sync? true})
    (k/assoc store :a 2 {:sync? true})
    (is (= 2 (k/get store :a nil {:sync? true})))
    (is (= [:a] (map :key (k/keys store {:sync? true}))))))

(deftest gc-through-the-store-preserves-current-state
  (with-vstore [store]
    (dotimes [i 10] (k/assoc store :a i {:sync? true}))
    (k/assoc store :b :keep {:sync? true})
    (let [reg (v/pin-registry)
          cur (n/with-write-txn [txn (:env store)] (s/next-sequence! txn))]
      (v/gc! (:env store) reg cur))
    (is (= 9 (k/get store :a nil {:sync? true})) "current value survives GC")
    (is (= :keep (k/get store :b nil {:sync? true})))
    (is (= #{:a :b} (set (map :key (k/keys store {:sync? true})))))
    (is (= 1 (count (v/history (:env store) :a))) "history collapsed")))

(deftest unversioned-store-is-unaffected
  (testing "mode A must pay nothing for mode B existing"
    (let [path (tmp-path)
          store (s/connect-store path)]
      (try
        (is (false? (:versioned? store)))
        (k/assoc store :a 1 {:sync? true})
        (k/assoc store :a 2 {:sync? true})
        (is (= 2 (k/get store :a nil {:sync? true})))
        (is (= 1 (count (remove #(= 0xFF (bit-and (aget ^bytes % 0) 0xff))
                                (n/lmdb-keys (:env store)))))
            "one user key, overwritten in place -- no version accumulated")
        (finally (s/release-store store) (delete-dir (File. path)))))))

(deftest mode-cannot-be-flipped-silently
  (testing "the layouts interoperate, but flipping changes what -dissoc means,
            so it must be explicit rather than silent"
    (let [path (tmp-path)]
      (try
        (let [store (s/connect-store path :versioned? true)]
          (k/assoc store :a 1 {:sync? true})
          (s/release-store store))
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"cannot be.*reopened"
                              (s/connect-store path :versioned? false)))
        (testing "and reopening without the option keeps whatever it was"
          (let [store (s/connect-store path)]
            (try (is (true? (:versioned? store)))
                 (finally (s/release-store store)))))
        (finally (delete-dir (File. path)))))))

;;; Regressions found by stress testing

(deftest scan-dedupes-versions
  (testing "scan/scan-keys must dedupe too, not just -keys. Stress testing
            found 396 keys where 360 were written -- the 36 rewrites each
            showed up twice."
    (with-vstore [store]
      (doseq [i (range 20)] (k/assoc store i {:v i} {:sync? true}))
      (doseq [i (range 0 20 3)] (k/assoc store i {:v i :again true} {:sync? true}))
      (is (= 20 (count (s/scan-keys store))) "each key exactly once")
      (is (= 20 (count (s/scan store))))
      (is (= (vec (range 20)) (vec (s/scan-keys store))))
      (testing "and the surviving entry is the NEWEST version"
        (is (every? (fn [[k v]] (= (boolean (:again v)) (zero? (mod k 3))))
                    (s/scan store)))))))

(deftest scan-dedupes-across-chunk-boundaries
  (testing "a version group can straddle a chunk edge, so the dedupe has to run
            over the flattened seq rather than per chunk"
    (with-vstore [store]
      (doseq [i (range 40)] (k/assoc store i i {:sync? true}))
      (doseq [i (range 40)] (k/assoc store i (* 10 i) {:sync? true}))
      (doseq [c [1 2 3 7 39 40 41 80]]
        (let [ks (vec (s/scan-keys store {:chunk-size c}))]
          (is (= (vec (range 40)) ks) (str "chunk-size " c)))))))

(deftest scan-hides-tombstoned-keys
  (with-vstore [store]
    (doseq [i (range 10)] (k/assoc store i i {:sync? true}))
    (doseq [i (range 0 10 2)] (k/dissoc store i {:sync? true}))
    (is (= [1 3 5 7 9] (vec (s/scan-keys store))))
    (is (= [1 3 5 7 9] (mapv first (s/scan store))))
    (is (= 5 (count (s/scan-keys store))) "count agrees with seq")
    (is (= 25 (reduce + 0 (map second (s/scan store)))) "reduce agrees too")))

(deftest with-pin-binds-the-sequence-not-the-id
  (testing "as-of takes a sequence. Binding the registry id reads naturally and
            is wrong: as-of would look up version 0 and silently find nothing."
    (with-vstore [store]
      (k/assoc store :a {:gen 0} {:sync? true})
      (let [at (n/with-write-txn [txn (:env store)] (s/next-sequence! txn))
            reg (v/pin-registry)]
        (dotimes [g 5] (k/assoc store :a {:gen (inc g)} {:sync? true}))
        (v/with-pin [pin reg at]
          (is (= at (v/pin-seq pin))
              "the bound Pin carries the SEQUENCE, not the registry id")
          (v/gc! (:env store) reg
                 (n/with-write-txn [txn (:env store)] (s/next-sequence! txn)))
          (is (some? (v/as-of (:env store) :a pin))
              "and it is directly usable as an as-of bound after GC"))))))

;;; Pin leases

(deftest expired-pin-stops-holding-the-watermark
  (testing "without a lease one leaked pin freezes collection forever, and
            since LMDB never returns space that is unrecoverable"
    ;; THE LEASE MUST OUTLIVE THE FIRST ASSERTION, and at 1 ms it did not.
    ;; This test wants a pin that is alive on line one and lapsed on line
    ;; three, so the lease is a race against everything between them -- a
    ;; safepoint, a JIT compilation, the scheduler. It lost roughly one run in
    ;; ten, as `expected 10, actual 100`: `watermark` returns the value it is
    ;; passed once nothing holds it, so an already-expired pin answers 100.
    ;;
    ;; 250 ms of headroom for the live assertion instead of 1, and a sleep past
    ;; it for the lapsed one. `now-ms` reads the system clock directly
    ;; (versioned.clj:90) and nothing injects it, so the margin IS the fix;
    ;; making this deterministic would mean threading a clock through
    ;; `pin-registry`, which is a change to production code to suit a test.
    (let [reg (v/pin-registry {:max-pin-age-ms 250})]
      (v/with-pin [pin reg 10]
        (is (= 10 (v/watermark reg 100)))
        (Thread/sleep 300)
        (is (= 100 (v/watermark reg 100)) "the lease lapsed, GC may proceed")
        (is (v/expired? pin))))))

(deftest expired-pin-fails-loudly
  (testing "expiring silently while still answering reads would serve post-GC
            state as though consistent -- worse than either failure alone"
    (with-vstore [store]
      (k/assoc store :a 1 {:sync? true})
      (let [reg (v/pin-registry {:max-pin-age-ms 1})]
        (v/with-pin [pin reg (n/with-write-txn [txn (:env store)]
                               (s/next-sequence! txn))]
          (Thread/sleep 30)
          (is (thrown-with-msg? clojure.lang.ExceptionInfo #"expired"
                                (v/as-of (:env store) :a pin))))))))

(deftest unexpiring-registry-is-the-default
  (let [reg (v/pin-registry)]
    (v/with-pin [pin reg 5]
      (Thread/sleep 5)
      (is (not (v/expired? pin)))
      (is (= 5 (v/watermark reg 100))))))

;;; Parallel mark

(deftest parallel-mark-matches-serial
  (with-vstore [store]
    (doseq [r (range 6) key (range 60)] (k/assoc store key {:r r} {:sync? true}))
    (let [reg (v/pin-registry)
          cur (n/with-write-txn [txn (:env store)] (s/next-sequence! txn))
          res (v/gc! (:env store) reg cur {:parallelism 4 :batch-size 50})]
      (is (pos? (:collected res)))
      (is (zero? (:skipped res)))
      (is (every? #(= {:r 5} (k/get store % nil {:sync? true})) (range 60))
          "parallel marking must preserve every current value")
      (is (every? #(= 1 (count (v/history (:env store) %))) (range 60))
          "and collect every superseded version, so no group was split across
           a range boundary and half-judged"))))

(deftest gc-cutoff-bounds-a-single-pass
  (testing "a first GC over a badly bloated store should be runnable in slices"
    (with-vstore [store]
      (doseq [r (range 8) key (range 30)] (k/assoc store key r {:sync? true}))
      (let [reg (v/pin-registry)
            cur (n/with-write-txn [txn (:env store)] (s/next-sequence! txn))
            first-pass (v/gc! (:env store) reg cur {:cutoff 20})]
        (is (<= (:collected first-pass) 60) "bounded, not the whole 210")
        (is (pos? (:collected first-pass)))
        ;; repeated passes converge
        (loop [i 0]
          (when (and (< i 30)
                     (pos? (:collected (v/gc! (:env store) reg cur {:cutoff 20}))))
            (recur (inc i))))
        (is (every? #(= 7 (k/get store % nil {:sync? true})) (range 30)))
        (is (every? #(= 1 (count (v/history (:env store) %))) (range 30))
            "slices converge to the same result as one pass")))))

;;; Compaction

(deftest compact-reclaims-file-space
  (testing "gc! frees pages for REUSE; only compaction returns them to the OS"
    (let [path (tmp-path) target (str (tmp-path) "-compact")
          store (s/connect-store path :versioned? true)]
      (try
        (doseq [r (range 40) key (range 50)]
          (k/assoc store key {:r r :pad (apply str (repeat 200 \x))} {:sync? true}))
        (let [reg (v/pin-registry)
              cur (n/with-write-txn [txn (:env store)] (s/next-sequence! txn))]
          (v/gc! (:env store) reg cur))
        (let [before (.length (java.io.File. path "data.mdb"))]
          (n/compact-to! (:env store) target)
          (let [after (.length (java.io.File. target "data.mdb"))]
            (is (pos? after))
            (is (< after before)
                (str "compacted " before " -> " after " bytes"))))
        (testing "and the compacted copy is a working store"
          (let [copy (s/connect-store target :versioned? true)]
            (try
              (is (every? #(= 39 (:r (k/get copy % nil {:sync? true}))) (range 50)))
              (finally (s/release-store copy)))))
        (finally (s/release-store store)
                 (delete-dir (File. path)) (delete-dir (File. target)))))))

;;; Store-level versioned API (symmetry with scan/get)

(deftest store-level-versioned-reads-decode
  (testing "v/latest takes an env and returns raw bytes; the store-level
            wrappers take a store and decode, matching scan and get"
    (with-vstore [store]
      (k/assoc store :a {:gen 0} {:sync? true})
      (let [at (s/current-sequence store)]
        (k/assoc store :a {:gen 1} {:sync? true})
        (is (= {:gen 1} (s/latest store :a)))
        (is (= {:gen 0} (s/as-of store :a at)))
        (is (= [{:gen 1} {:gen 0}] (mapv second (s/history store :a))))
        (testing "a tombstone is visible in history and hidden from latest"
          (k/dissoc store :a {:sync? true})
          (is (nil? (s/latest store :a)))
          (is (= ::s/deleted (second (first (s/history store :a))))))))))

(deftest store-level-gc-and-current-sequence
  (with-vstore [store]
    (dotimes [i 6] (k/assoc store :a i {:sync? true}))
    (let [reg (v/pin-registry)
          r (s/gc! store reg {:parallelism 2})]
      (is (pos? (:collected r)))
      (is (= 5 (s/latest store :a)))
      (is (= 1 (count (s/history store :a)))))))

(deftest current-sequence-never-repeats
  (testing "it ALLOCATES rather than peeking: a peeked sequence could be handed
            to a later write, and a pin taken on it would protect the wrong point"
    (with-vstore [store]
      (let [xs (repeatedly 5 #(s/current-sequence store))]
        (is (apply distinct? xs))
        (is (= xs (sort xs)))))))

;;; Memory-safety and concurrency regressions

(deftest unresolved-pin-blocks-collection
  (testing "the pin TOCTOU: gc! could read an empty registry between a caller
            obtaining a sequence and registering it, and collect exactly what
            the pin was about to protect -- silently"
    (let [reg (v/pin-registry)
          id (v/-reserve-pin! reg)]
      (is (zero? (v/watermark reg 100))
          "while any pin is unresolved the watermark collects NOTHING")
      (v/-resolve-pin! reg id 40)
      (is (= 40 (v/watermark reg 100)))
      (v/-unpin! reg id)
      (is (= 100 (v/watermark reg 100))))))

(deftest gc-collects-nothing-while-a-pin-is-being-taken
  (with-vstore [store]
    (dotimes [i 5] (k/assoc store :a i {:sync? true}))
    (let [reg (v/pin-registry)
          id (v/-reserve-pin! reg)]
      (try
        (is (zero? (:collected (s/gc! store reg)))
            "a concurrent GC must do less work, not delete under a pin in flight")
        (is (= 5 (count (s/history store :a))))
        (finally (v/-unpin! reg id))))))

(deftest connect-store-does-not-leak-the-env-on-config-error
  (testing "detect-format! throws after open-env succeeded; leaking the env
            holds LMDB's lock file and reader slot with no handle to close"
    (let [path (tmp-path)]
      (try
        (.mkdirs (File. ^String path))
        (let [env (n/open-env path {})]
          (try (n/lmdb-put env s/format-marker-key
                           (boring.core/encode {:format-version 99}))
               (finally (n/close-env env))))
        (dotimes [_ 20]
          (is (thrown? clojure.lang.ExceptionInfo (s/connect-store path))))
        (testing "and the path is still openable afterwards, so nothing is wedged"
          (is (thrown? clojure.lang.ExceptionInfo (s/connect-store path))))
        (finally (delete-dir (File. path)))))))

(deftest concurrent-reads-during-release-do-not-crash
  (testing "with-read-txn must hold the env lock for the WHOLE transaction; a
            lock taken only around part of it lets close-env munmap underneath
            an open read txn, which is a SIGSEGV rather than an exception"
    (dotimes [_ 3]
      (let [path (tmp-path)
            store (s/connect-store path)]
        (try
          (doseq [i (range 200)] (k/assoc store i i {:sync? true}))
          (let [stop (atom false)
                readers (doall (for [_ (range 4)]
                                 (future
                                   (loop [n 0]
                                     (if @stop
                                       n
                                       (do (try (doall (s/scan-keys store))
                                                (catch Throwable _ nil))
                                           (recur (inc n))))))))]
            (Thread/sleep 40)
            (s/release-store store)
            (reset! stop true)
            (is (every? #(number? (deref % 5000 :timeout)) readers)
                "readers must terminate -- a crash takes down the JVM, a closed
                 env raises an ordinary exception"))
          (finally (delete-dir (File. path))))))))

;;; The protocol ops that forgot which mode they were in

(deftest multi-key-ops-address-versioned-keys
  (testing "a versioned entry lives at `versioned-key(k, seq)` and the mode-A
            key NEVER EXISTS, so an op that encodes the plain store key reads
            and writes a slot nothing else uses. `-multi-get`, `-multi-assoc`,
            `-multi-dissoc` and `-bget` all did, while `-get`, `-assoc-in`,
            `-dissoc` and `-bassoc` did not -- so the two halves of the store
            disagreed about where a value lives, silently."
    (with-vstore [store]
      (k/assoc store :a 1 {:sync? true})
      (testing "multi-get must see what assoc wrote"
        (is (= {:a 1} (k/multi-get store [:a] {:sync? true}))
            "returned {} before: it read a key assoc never wrote"))
      (testing "multi-assoc must leave a VERSION, not a mode-A entry"
        (k/multi-assoc store {:m1 10 :m2 20} {:sync? true})
        (is (= 10 (k/get store :m1 nil {:sync? true})))
        (is (= {:m1 10 :m2 20} (k/multi-get store [:m1 :m2] {:sync? true})))
        (is (= 1 (count (v/history (:env store) :m1)))
            "one version, at a versioned key")
        (k/assoc store :m1 11 {:sync? true})
        (is (= 11 (k/get store :m1 nil {:sync? true}))
            "and a later write supersedes it rather than being shadowed by it")
        (is (= 2 (count (v/history (:env store) :m1)))))
      (testing "multi-dissoc must tombstone"
        (k/assoc store :d 1 {:sync? true})
        (is (= {:d true} (k/multi-dissoc store [:d] {:sync? true})))
        (is (nil? (k/get store :d nil {:sync? true}))
            "the value was still readable before: the delete removed nothing")
        (is (false? (k/exists? store :d {:sync? true})))
        (is (not (contains? (set (map :key (k/keys store {:sync? true}))) :d))
            "and it is gone from the listing too"))
      (testing "multi-dissoc reports whether the key was there"
        (is (= {:never false} (k/multi-dissoc store [:never] {:sync? true}))))
      (testing "bget must read what bassoc wrote"
        (k/bassoc store :b (.getBytes "hello" "UTF-8") {:sync? true})
        (is (= "hello" (k/bget store :b
                               (fn [{:keys [input-stream]}]
                                 (when input-stream (slurp input-stream)))
                               {:sync? true}))
            "returned nil before: -bassoc wrote a versioned key and -bget read
             the mode-A one")))))

(deftest gc-sweep-actually-deletes-on-a-versioned-store
  (testing "konserve's GC sweep is `k/keys` then `multi-dissoc`. With
            multi-dissoc deleting nothing on a versioned store, GC ran, reported
            success, and left every entry in place."
    (with-vstore [store]
      (doseq [i (range 10)] (k/assoc store [:u i] {:n i} {:sync? true}))
      (is (= 10 (count (k/keys store {:sync? true}))))
      (k/multi-dissoc store (mapv (fn [i] [:u i]) (range 10)) {:sync? true})
      (is (= [] (map :key (k/keys store {:sync? true})))
          "every key gone from the listing")
      (doseq [i (range 10)]
        (is (nil? (k/get store [:u i] nil {:sync? true}))
            (str "and unreadable at " i))))))

(deftest gc-marks-large-documents-without-reading-them
  (testing "the mark pass asks ONE question of each value -- is it empty -- and
            answers it from the length, inside the read transaction. Values
            above the row-fn's copy threshold therefore go through the
            zero-copy source, which is the path large documents take and which
            nothing else in this namespace exercises.

            Measured over 2000 documents of 11.8 KB: 1.475 us/row when the mark
            copied every value out to check a length, 0.104 now. The new cost
            is FLAT in document size -- 0.126 at 99 B and 0.104 at 11.8 KB --
            because it no longer reads the documents at all."
    (with-vstore [store]
      (let [big (fn [i] {:id i :body (vec (range 4000))})]
        (doseq [i (range 20)] (k/assoc store [:u i] (big i) {:sync? true}))
        ;; a second version each, so there is something to collect
        (doseq [i (range 20)] (k/assoc store [:u i] (assoc (big i) :v 2) {:sync? true}))
        (doseq [i (range 0 20 4)] (k/dissoc store [:u i] {:sync? true}))
        (let [reg (v/pin-registry)
              cur (n/with-write-txn [txn (:env store)] (s/next-sequence! txn))
              before (set (map :key (k/keys store {:sync? true})))]
          (v/gc! (:env store) reg cur)
          (is (= before (set (map :key (k/keys store {:sync? true}))))
              "the live set is unchanged by collection")
          (doseq [i (range 20)]
            (if (zero? (mod i 4))
              (is (nil? (k/get store [:u i] nil {:sync? true}))
                  (str "deleted key " i " stays deleted"))
              (is (= (assoc (big i) :v 2) (k/get store [:u i] nil {:sync? true}))
                  (str "surviving key " i " keeps its newest version"))))
          (is (every? #(<= (count (v/history (:env store) [:u %])) 1) (range 1 20 4))
              "and the superseded versions really were collected"))))))
