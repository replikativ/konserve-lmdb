(ns konserve-lmdb.format-test
  "Format-version detection and the v1 compatibility path."
  (:require [clojure.test :refer [deftest testing is]]
            [konserve.core :as k]
            [konserve-lmdb.store :as s]
            [konserve-lmdb.native :as n]
            [konserve-lmdb.buffer :as buf]
            [konserve-lmdb.keys :as kk]
            [konserve-lmdb.migrate :as mig]
            [boring.core :as boring])
  (:import [java.io File]
           [java.util UUID]))

(defn- tmp-path [] (str "/tmp/klmdb-fmt-" (UUID/randomUUID)))

(defn- delete-dir [^File dir]
  (when (.exists dir)
    (doseq [^File f (.listFiles dir)] (.delete f))
    (.delete dir)))

(defn- make-v1-store!
  "A store as it existed before format v2: v1-encoded keys, no marker."
  [path entries]
  (.mkdirs (File. ^String path))
  (let [env (n/open-env path {})]
    (try
      (doseq [[k v] entries]
        (n/lmdb-put env (buf/encode k)
                    (buf/encode {:meta {:key k :type :edn} :value v})))
      (finally (n/close-env env)))))

(deftest new-store-is-v2-and-marked
  (let [path (tmp-path)]
    (try
      (let [store (s/connect-store path)]
        (try
          (is (= :v2 (:key-format store)))
          (k/assoc store :a 1 {:sync? true})
          (is (= 1 (k/get store :a nil {:sync? true})))
          (finally (s/release-store store))))
      (testing "the marker survives and the store reopens as v2"
        (let [store (s/connect-store path)]
          (try
            (is (= :v2 (:key-format store)))
            (is (= 1 (k/get store :a nil {:sync? true})))
            (finally (s/release-store store)))))
      (finally (delete-dir (File. path))))))

(deftest new-store-writes-v2-key-bytes
  (testing "assert on the BYTES, not on the config -- a key-format field that
            is not actually reaching the encoder looks identical from outside"
    (let [path (tmp-path)]
      (try
        (let [store (s/connect-store path)]
          (try
            (k/assoc store :some-key 1 {:sync? true})
            (finally (s/release-store store))))
        (let [env (n/open-env path {})]
          (try
            (let [raw (set (map vec (n/lmdb-keys env)))]
              (is (contains? raw (vec (kk/store-key :some-key)))
                  "the stored key must be the v2 encoding")
              (is (not (contains? raw (vec (buf/encode :some-key))))
                  "and must NOT be the v1 encoding"))
            (finally (n/close-env env))))
        (finally (delete-dir (File. path)))))))

(deftest marker-is-not-a-user-key
  (let [path (tmp-path)]
    (try
      (let [store (s/connect-store path)]
        (try
          (k/assoc store :a 1 {:sync? true})
          (k/assoc store :b 2 {:sync? true})
          (is (= #{:a :b} (set (map :key (k/keys store {:sync? true}))))
              "the format marker must not surface through -keys")
          (finally (s/release-store store))))
      (finally (delete-dir (File. path))))))

(deftest existing-v1-store-keeps-working
  (testing "WARN, KEEP WORKING, DO NOT REFUSE -- a store that worked before the
            version bump must still work after it"
    (let [path (tmp-path)]
      (try
        (make-v1-store! path {:old {:written "before"}})
        (let [store (s/connect-store path)]
          (try
            (is (= :v1 (:key-format store)))
            (is (= {:written "before"} (k/get store :old nil {:sync? true})))
            (is (= #{:old} (set (map :key (k/keys store {:sync? true})))))
            (testing "and it stays v1 for writes, so keys remain findable"
              (k/assoc store :new {:written "after"} {:sync? true})
              (is (= {:written "after"} (k/get store :new nil {:sync? true}))))
            (finally (s/release-store store))))
        (finally (delete-dir (File. path)))))))

(deftest v1-store-is-not-silently-upgraded
  (testing "an in-place key migration is impossible -- v1 and v2 keys are both
            just bytes with no discriminator -- so connect must not attempt one"
    (let [path (tmp-path)]
      (try
        (make-v1-store! path {:old 1})
        (let [store (s/connect-store path)]
          (try
            (k/assoc store :new 2 {:sync? true})
            (finally (s/release-store store))))
        (let [env (n/open-env path {})]
          (try
            (let [raw (set (map vec (n/lmdb-keys env)))]
              (is (contains? raw (vec (buf/encode :new)))
                  "a write to a v1 store must use v1 key bytes")
              (is (not (contains? raw (vec (kk/store-key :new))))))
            (finally (n/close-env env))))
        (finally (delete-dir (File. path)))))))

(deftest format-option-forces-v2
  (let [path (tmp-path)]
    (try
      (make-v1-store! path {:old 1})
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"format v1"
                            (s/connect-store path :format :v2))
          "deployments that need the ordering guarantee can demand it")
      (finally (delete-dir (File. path))))))

(deftest format-option-accepts-v1
  (testing ":format :v1 opens a v1 store without the warning"
    (let [path (tmp-path)]
      (try
        (make-v1-store! path {:old 1})
        (let [store (s/connect-store path :format :v1)]
          (try
            (is (= :v1 (:key-format store)))
            (is (= 1 (k/get store :old nil {:sync? true})))
            (finally (s/release-store store))))
        (finally (delete-dir (File. path)))))))

(deftest unknown-future-version-is-refused
  (testing "a store written by a newer konserve-lmdb must not be opened and
            misread -- that would corrupt it"
    (let [path (tmp-path)]
      (try
        (.mkdirs (File. ^String path))
        (let [env (n/open-env path {})]
          (try
            (n/lmdb-put env s/format-marker-key (boring/encode {:format-version 99}))
            (finally (n/close-env env))))
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"does not.*understand"
                              (s/connect-store path)))
        (finally (delete-dir (File. path)))))))

(deftest v2-keys-are-ordered-in-a-real-store
  (testing "the point of the whole change: LMDB now stores keys in value order"
    (let [path (tmp-path)]
      (try
        (let [store (s/connect-store path)]
          (try
            (doseq [k (shuffle ["z" "aa" "a" "b" "zz" "ab" "" "aaa"])]
              (k/assoc store k 1 {:sync? true}))
            (finally (s/release-store store))))
        (let [env (n/open-env path {})]
          (try
            (is (= ["" "a" "aa" "aaa" "ab" "b" "z" "zz"]
                   (->> (n/lmdb-keys env)
                        ;; skip the reserved 0xFF space, not "short keys"
                        (remove #(= 0xFF (bit-and (aget ^bytes % 0) 0xff)))
                        (mapv kk/store-key->user-key)))
                "byte order == value order, so \"z\" no longer sorts after \"aa\"")
            (finally (n/close-env env))))
        (finally (delete-dir (File. path)))))))

;;; Reserved keyspace and the store sequence (mode B groundwork)

(deftest reserved-keys-are-invisible
  (testing "everything under the 0xFF prefix is store-internal and must not
            surface as a user key"
    (let [path (tmp-path)]
      (try
        (let [store (s/connect-store path)]
          (try
            (k/assoc store :a 1 {:sync? true})
            ;; allocate a sequence, so the counter key exists alongside the marker
            (n/with-write-txn [txn (:env store)] (s/next-sequence! txn))
            (is (= [:a] (map :key (k/keys store {:sync? true}))))
            (is (= [:a] (vec (s/scan-keys store))))
            (finally (s/release-store store))))
        (let [env (n/open-env path {})]
          (try
            (is (= 3 (count (n/lmdb-keys env)))
                "one user key plus the marker and the sequence counter")
            (finally (n/close-env env))))
        (finally (delete-dir (File. path)))))))

(deftest sequence-is-monotonic-and-durable
  ;; The version coordinate is a 64-bit HLC, so it is strictly monotonic and
  ;; unique (not the old contiguous 1,2,3 counter) and carries wall-clock time.
  (let [path (tmp-path)]
    (try
      (let [store (s/connect-store path)]
        (try
          (let [now    (System/currentTimeMillis)
                coords (vec (for [_ (range 3)]
                              (n/with-write-txn [txn (:env store)]
                                (s/next-sequence! txn))))]
            (is (apply < coords) "strictly monotonic")
            (is (apply distinct? coords) "and unique")
            (is (<= (Math/abs (- now (bit-shift-right (long (first coords)) 16))) 1000)
                "the high bits carry wall-clock milliseconds"))
          (finally (s/release-store store))))
      (testing "and it never goes backwards across a reopen (durable)"
        (let [before (let [store (s/connect-store path)]
                       (try (n/with-write-txn [txn (:env store)] (s/next-sequence! txn))
                            (finally (s/release-store store))))
              after  (let [store (s/connect-store path)]
                       (try (n/with-write-txn [txn (:env store)] (s/next-sequence! txn))
                            (finally (s/release-store store))))]
          (is (< before after) "the coordinate resumes strictly ahead of the persisted one")))
      (finally (delete-dir (File. path))))))

(deftest sequence-never-repeats-under-concurrency
  (testing "a repeat would mean two versions colliding on one key -- the hazard a
            bare wall clock would cause. The HLC's logical low bits break
            same-millisecond ties, so even a burst hands out only distinct
            coordinates (non-contiguous is fine; a collision is not)."
    (let [path (tmp-path)]
      (try
        (let [store (s/connect-store path)]
          (try
            (let [results (->> (range 8)
                               (map (fn [_] (future
                                              (doall (for [_ (range 25)]
                                                       (n/with-write-txn [txn (:env store)]
                                                         (s/next-sequence! txn)))))))
                               doall
                               (mapcat deref))]
              (is (= 200 (count results)))
              (is (apply distinct? results) "no coordinate may be handed out twice"))
            (finally (s/release-store store))))
        (finally (delete-dir (File. path)))))))

;;; Zero-copy escape safety

(deftest a-retained-zero-copy-buffer-fails-loudly
  (testing "get-decode hands a caller-supplied fn a ByteBuffer over LMDB's own
            mapping. Retaining it used to yield a GLOBAL-SCOPE segment -- always
            alive as far as FFM is concerned -- so a later read was a SIGSEGV or
            silent garbage. Binding it to the call's arena makes the escape an
            ordinary exception. Measured to cost nothing on the decode path."
    (let [path (tmp-path)
          store (s/connect-store path)]
      (try
        (k/assoc store :a {:v 1} {:sync? true})
        (let [escaped (s/get-decode store :a identity)]
          (is (some? escaped) "the buffer is handed out")
          (is (thrown? IllegalStateException (.get ^java.nio.ByteBuffer escaped 0))
              "but using it after the transaction throws rather than reading
               freed memory"))
        (testing "and the normal decode path is unaffected"
          (is (= {:v 1} (k/get store :a nil {:sync? true}))))
        (finally (s/release-store store) (delete-dir (File. path)))))))

;;; Navigability defaults

(deftest new-stores-are-navigable-by-default
  (testing "projection is what this store is fastest at, and stringref makes it
            impossible. Pay the space by default; let a size-critical
            deployment opt out."
    (let [path (tmp-path)]
      (try
        (let [store (s/connect-store path)]
          (try (is (true? (:navigable? store)))
               (finally (s/release-store store))))
        (testing "and it is recorded, so reopening does not depend on the default"
          (let [store (s/connect-store path)]
            (try (is (true? (:navigable? store)))
                 (finally (s/release-store store)))))
        (finally (delete-dir (File. path)))))))

(deftest an-existing-store-keeps-its-encoding-when-the-default-flips
  (testing "a store created non-navigable must not silently start writing a
            different encoding because the library default changed"
    (let [path (tmp-path)]
      (try
        (let [store (s/connect-store path :navigable? false)]
          (try (is (false? (:navigable? store)))
               (k/assoc store :a 1 {:sync? true})
               (finally (s/release-store store))))
        (let [store (s/connect-store path)]      ; no option: take the marker
          (try (is (false? (:navigable? store))
                   "the marker wins over the library default")
               (finally (s/release-store store))))
        (testing "but it can be opted in explicitly, unlike :versioned?"
          (let [store (s/connect-store path :navigable? true)]
            (try (is (true? (:navigable? store)))
                 (finally (s/release-store store)))))
        (finally (delete-dir (File. path)))))))

(deftest project-answers-a-blob-written-before-the-switch
  (testing "the encodings interoperate on read, so a store can hold both.

            This test used to assert that `project` REFUSED such a blob, and
            that premise was false: `boring.nav` stands on the stringref tag,
            has no view for it, falls back to realising the item, and returns
            the correct value. The refusal was a guard added on the strength of
            a claim nobody had checked -- so it rejected rows boring answers
            correctly, and this test locked that in.

            Slower per row, because realising is a decode. Correct, which is
            what a caller who did not choose which rows are old needs."
    (let [path (tmp-path)]
      (try
        (let [store (s/connect-store path :navigable? false)]
          (try (k/assoc store :old {:v 1} {:sync? true})
               (finally (s/release-store store))))
        (let [store (s/connect-store path :navigable? true)]
          (try
            (k/assoc store :new {:v 2} {:sync? true})
            (is (= {:v 1} (k/get store :old nil {:sync? true}))
                "the old blob still decodes")
            (is (= #{[:old 1] [:new 2]} (set (s/project store {} [:v])))
                "and project answers BOTH encodings")
            (is (= #{1 2} (s/project-reduce store {:keys? false} [[:v]]
                                            (fn [acc [v]] (conj acc v)) #{}))
                "as does project-reduce")
            (finally (s/release-store store))))
        (finally (delete-dir (File. ^String path)))))))

(deftest a-migrated-store-is-navigable-and-can-project
  (testing "detect-format! reads every flag from the MARKER and nowhere else,
            so a flag the migration omits is not a default -- it is nil, and
            `(boolean nil)` is false. `:navigable?` was omitted, which made
            every migrated store refuse `project` and `fold` with a message
            about stringref that had nothing to do with the real cause."
    (let [v1 (tmp-path) v3 (tmp-path)]
      (try
        (make-v1-store! v1 (into {} (map (fn [i] [[:u i] {:n i}])) (range 20)))
        (mig/migrate-store! v1 v3)
        (let [store (s/connect-store v3)]
          (try
            (is (true? (:navigable? store)) "navigable by default, as a new store is")
            (is (= 20 (count (k/keys store {:sync? true}))))
            (is (= {:n 7} (k/get store [:u 7] nil {:sync? true})))
            (is (= 20 (count (into [] (s/project store {:prefix [:u]} [:n]))))
                "and project works, which is the whole point of the flag")
            (finally (s/release-store store))))
        (testing "and it can be declined explicitly"
          (let [v3b (tmp-path)]
            (try
              (mig/migrate-store! v1 v3b :navigable? false)
              (let [store (s/connect-store v3b)]
                (try (is (false? (:navigable? store)))
                     (finally (s/release-store store))))
              (finally (delete-dir (File. ^String v3b))))))
        (finally (delete-dir (File. ^String v1)) (delete-dir (File. ^String v3)))))))
