(ns konserve-lmdb.range-test
  "Ordered access and v1 -> v2 migration."
  (:require [clojure.test :refer [deftest testing is are]]
            [konserve.core :as k]
            [konserve-lmdb.store :as s]
            [konserve-lmdb.migrate :as mig]
            [konserve-lmdb.native :as n]
            [konserve-lmdb.buffer :as buf])
  (:import [java.io File]
           [java.util UUID]))

(defn- tmp-path [] (str "/tmp/klmdb-rng-" (UUID/randomUUID)))

(defn- delete-dir [^File dir]
  (when (.exists dir)
    (doseq [^File f (.listFiles dir)] (.delete f))
    (.delete dir)))

(defmacro with-store [[sym & [entries]] & body]
  `(let [path# (tmp-path)]
     (try
       (let [~sym (s/connect-store path#)]
         (try
           (doseq [[k# v#] ~entries] (k/assoc ~sym k# v# {:sync? true}))
           ~@body
           (finally (s/release-store ~sym))))
       (finally (delete-dir (File. path#))))))

;;; scan

(deftest scan-whole-store-is-ordered
  (with-store [store (zipmap (shuffle ["z" "aa" "a" "b" "zz" "ab" "" "aaa"])
                             (repeat 1))]
    (is (= ["" "a" "aa" "aaa" "ab" "b" "z" "zz"] (vec (s/scan-keys store))))
    (is (= ["" "a" "aa" "aaa" "ab" "b" "z" "zz"]
           (mapv first (s/scan store))))))

(deftest scan-range-is-half-open
  (with-store [store (zipmap ["a" "b" "c" "d" "e"] (repeat 1))]
    (testing ":from inclusive, :to exclusive"
      (is (= ["b" "c" "d"] (vec (s/scan-keys store {:from "b" :to "e"})))))
    (testing ":to-inclusive? widens it"
      (is (= ["b" "c" "d" "e"]
             (vec (s/scan-keys store {:from "b" :to "e" :to-inclusive? true})))))
    (testing "open ends"
      (is (= ["c" "d" "e"] (vec (s/scan-keys store {:from "c"}))))
      (is (= ["a" "b"] (vec (s/scan-keys store {:to "c"})))))))

(deftest scan-returns-values
  (with-store [store {"a" {:n 1} "b" {:n 2} "c" {:n 3}}]
    (is (= [["a" {:n 1}] ["b" {:n 2}]]
           (vec (s/scan store {:from "a" :to "c"}))))))

(deftest scan-limit
  (with-store [store (zipmap ["a" "b" "c" "d" "e"] (repeat 1))]
    (is (= ["a" "b"] (vec (s/scan-keys store {:limit 2}))))))

(deftest scan-numeric-keys-order-numerically
  (with-store [store (zipmap (shuffle [-100 -5 -1 0 1 5 100 1000]) (repeat 1))]
    (is (= [-100 -5 -1 0 1 5 100 1000] (vec (s/scan-keys store)))
        "negatives first -- the v1 encoding sorted them last")))

;;; prefix

(deftest prefix-scan-on-tuple-keys
  (with-store [store {["user" 1] :a ["user" 2] :b ["user" 3] :c
                      ["post" 1] :d ["users" 1] :e}]
    (is (= [["user" 1] ["user" 2] ["user" 3]]
           (vec (s/scan-keys store {:prefix ["user"]}))))))

(deftest prefix-does-not-bleed-into-longer-strings
  (testing "the string terminator makes the prefix EXACT: \"users\" must not
            match a scan for \"user\", which is the classic prefix-scan bug"
    (with-store [store {["user" 1] :a ["users" 1] :b ["userx" 1] :c ["use" 1] :d}]
      (is (= [["user" 1]] (vec (s/scan-keys store {:prefix ["user"]}))))
      (is (= [["use" 1]] (vec (s/scan-keys store {:prefix ["use"]})))))))

(deftest prefix-and-from-to-are-exclusive
  (with-store [store {["a" 1] :x}]
    (is (thrown? clojure.lang.ExceptionInfo
                 (doall (s/scan-keys store {:prefix ["a"] :from ["a"]}))))))

;;; chunking

(deftest chunked-scan-crosses-boundaries-exactly-once
  (testing "a chunked scan must not drop or repeat entries at a chunk edge --
            the resume key is last-key||0x00, which is the smallest key strictly
            greater than the last one seen"
    (with-store [store (zipmap (map #(format "k%04d" %) (range 1000)) (repeat 1))]
      (doseq [chunk [1 2 3 7 999 1000 1001]]
        (let [ks (vec (s/scan-keys store {:chunk-size chunk}))]
          (is (= 1000 (count ks)) (str "chunk-size " chunk " lost or repeated"))
          (is (= ks (sort ks)) (str "chunk-size " chunk " broke ordering"))
          (is (apply distinct? ks) (str "chunk-size " chunk " repeated a key")))))))

(deftest scan-is-lazy
  (with-store [store (zipmap (map #(format "k%04d" %) (range 500)) (repeat 1))]
    (is (= 3 (count (take 3 (s/scan-keys store {:chunk-size 2})))))))

;;; reduce-range

(deftest range-is-reducible-and-seqable
  (testing "clojure.core works on a Range directly -- that is the point of
            implementing the interfaces instead of exporting reduce-range"
    (with-store [store (zipmap ["a" "b" "c" "d"] [1 2 3 4])]
      (is (= 3 (reduce (fn [acc [_ v]] (+ acc v)) 0 (s/scan store {:to "c"}))))
      (is (= 10 (transduce (map second) + 0 (s/scan store))))
      (is (= ["a" "b" "c" "d"] (into [] (s/scan-keys store))))
      (is (= "a" (first (s/scan-keys store))))
      (is (= 4 (count (s/scan-keys store))))
      (is (= ["a" "b"] (vec (take 2 (s/scan-keys store)))))
      (is (= ["b" "d"] (vec (filter #{"b" "d"} (s/scan-keys store))))))))

(deftest reduce-stops-at-reduced-across-chunks
  (testing "clojure.core/reduce UNWRAPS a reduced, so a chunked reduction that
            delegates naively loses the stop signal and keeps scanning"
    (with-store [store (zipmap (map #(format "k%04d" %) (range 200)) (repeat 1))]
      (let [seen (atom 0)]
        (is (= :stop (reduce (fn [_ _]
                               (if (< (swap! seen inc) 5) :go (reduced :stop)))
                             :init
                             (s/scan-keys store {:chunk-size 2}))))
        (is (= 5 @seen) "must stop at the 5th entry, not finish the store")))))

;;; the marker never surfaces

(deftest marker-is-invisible-to-scans
  (with-store [store {"a" 1 "b" 2}]
    (is (= ["a" "b"] (vec (s/scan-keys store))))
    (is (= 2 (count (s/scan store))))))

;;; v1 refusal

(deftest ordered-access-refuses-on-v1
  (testing "on a v1 store a range scan would return a plausible WRONG set
            rather than fail, so it must refuse instead"
    (let [path (tmp-path)]
      (try
        (.mkdirs (File. ^String path))
        (let [env (n/open-env path {})]
          (try
            (n/lmdb-put env (buf/encode :old)
                        (buf/encode {:meta {:key :old :type :edn} :value 1}))
            (finally (n/close-env env))))
        (let [store (s/connect-store path)]
          (try
            (is (= :v1 (:key-format store)))
            (is (thrown-with-msg? clojure.lang.ExceptionInfo #"needs format v2"
                                  (s/scan store)))
            (is (thrown-with-msg? clojure.lang.ExceptionInfo #"needs format v2"
                                  (s/scan-keys store)))
            (finally (s/release-store store))))
        (finally (delete-dir (File. path)))))))

;;; migration

(defn- make-v1-store! [path entries]
  (.mkdirs (File. ^String path))
  (let [env (n/open-env path {})]
    (try
      (doseq [[k v] entries]
        (n/lmdb-put env (buf/encode k)
                    (buf/encode {:meta {:key k :type :edn} :value v})))
      (finally (n/close-env env)))))

(deftest migration-produces-a-working-v2-store
  (let [from (tmp-path) to (tmp-path)
        entries {"a" {:n 1} "z" {:n 2} "aa" {:n 3} :kw {:n 4} 7 {:n 5}}]
    (try
      (make-v1-store! from entries)
      (let [result (mig/migrate-store! from to)]
        (is (= 5 (:entries result)))
        (is (:verified result)))
      (let [store (s/connect-store to)]
        (try
          (is (= :v2 (:key-format store)) "the migrated store is v2")
          (doseq [[k v] entries]
            (is (= v (k/get store k nil {:sync? true})) (str "value for " (pr-str k))))
          (testing "and it is now ordered, which is the point"
            (is (= ["a" "aa" "z"] (vec (s/scan-keys store {:from "a" :to "zz"})))))
          (finally (s/release-store store))))
      (testing "the source is left untouched"
        (let [store (s/connect-store from :format :v1)]
          (try
            (is (= {:n 1} (k/get store "a" nil {:sync? true})))
            (finally (s/release-store store)))))
      (finally (delete-dir (File. from)) (delete-dir (File. to))))))

(deftest migration-refuses-an-existing-target
  (let [from (tmp-path) to (tmp-path)]
    (try
      (make-v1-store! from {"a" 1})
      (.mkdirs (File. ^String to))
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"already exists"
                            (mig/migrate-store! from to)))
      (finally (delete-dir (File. from)) (delete-dir (File. to))))))

(deftest migration-refuses-a-v2-source
  (let [from (tmp-path) to (tmp-path)]
    (try
      (let [store (s/connect-store from)]
        (k/assoc store "a" 1 {:sync? true})
        (s/release-store store))
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"not format v1"
                            (mig/migrate-store! from to)))
      (finally (delete-dir (File. from)) (delete-dir (File. to))))))

;;; Reverse scans, full range types, key pushdown

(deftest reverse-scan
  (testing "descending is a seek-to-end and step back, not the forward walk
            reversed -- so it needs its own entry point and bound checks"
    (with-store [store (zipmap ["a" "b" "c" "d" "e"] [1 2 3 4 5])]
      (is (= ["e" "d" "c" "b" "a"] (vec (s/scan-keys store {:reverse? true}))))
      (is (= [["e" 5] ["d" 4]]
             (vec (s/scan store {:reverse? true :limit 2})))
          "latest-N, the case reverse exists for")
      (testing "bounded both ends"
        (is (= ["d" "c" "b"]
               (vec (s/scan-keys store {:from "b" :to "e" :reverse? true})))))
      (testing "chunked, across every boundary"
        (doseq [c [1 2 3 4 5 6]]
          (is (= ["e" "d" "c" "b" "a"]
                 (vec (s/scan-keys store {:reverse? true :chunk-size c})))
              (str "chunk-size " c))))
      (testing "reduce path too, which resumes independently of seq"
        (is (= "edcba" (reduce str "" (s/scan-keys store {:reverse? true
                                                          :chunk-size 2})))))
      (testing "and count"
        (is (= 5 (count (s/scan-keys store {:reverse? true :chunk-size 2}))))))))

(deftest reverse-on-empty-and-single
  (with-store [store {}]
    (is (= [] (vec (s/scan-keys store {:reverse? true})))))
  (with-store [store {"only" 1}]
    (is (= ["only"] (vec (s/scan-keys store {:reverse? true}))))))

(deftest all-nine-forward-range-types
  (with-store [store (zipmap ["a" "b" "c" "d" "e"] (repeat 1))]
    (are [expected spec] (= expected (vec (s/scan-keys store spec)))
      ["a" "b" "c" "d" "e"] {}
      ["b" "c" "d"]         {:from "b" :to "e"}
      ["b" "c" "d" "e"]     {:from "b" :to "e" :to-inclusive? true}
      ["c" "d"]             {:from "b" :to "e" :from-inclusive? false}
      ["c" "d" "e"]         {:from "b" :to "e" :from-inclusive? false
                             :to-inclusive? true}
      ["b" "c" "d" "e"]     {:from "b"}
      ["c" "d" "e"]         {:from "b" :from-inclusive? false}
      ["a" "b"]             {:to "c"}
      ["a" "b" "c"]         {:to "c" :to-inclusive? true})))

(deftest key-predicate-is-pushed-down
  (testing "a rejected key must not have its value decoded -- that is the
            whole point of pushing the predicate to the cursor"
    (with-store [store (zipmap ["a" "b" "c" "d"] [1 2 3 4])]
      (is (= ["b" "d"] (vec (s/scan-keys store {:key-pred #{"b" "d"}}))))
      (is (= [["b" 2] ["d" 4]] (vec (s/scan store {:key-pred #{"b" "d"}}))))
      (testing "and it composes with bounds and direction"
        (is (= ["d" "b"] (vec (s/scan-keys store {:key-pred #{"b" "d"}
                                                  :reverse? true}))))))))

(deftest key-predicate-does-not-decode-rejected-values
  (testing "measured rather than asserted structurally: a value that would
            throw on decode must never be decoded when its key is rejected"
    (with-store [store {"good" 1}]
      ;; a blob that is neither legacy nor valid boring
      (s/put store "bad" (byte-array [0x7F 0x7F 0x7F]))
      (is (= ["good"] (vec (s/scan-keys store {:key-pred #{"good"}}))))
      (is (= [["good" 1]] (vec (s/scan store {:key-pred #{"good"}})))
          "decoding \"bad\" would throw; the predicate must prevent it"))))

;;; Sharp edges found by probing the API in the REPL

(deftest range-spec-refuses-unknown-keys
  (testing "a misspelled :reverse or :form silently returned the WHOLE store in
            the wrong order -- options accepted and ignored is the failure mode
            this codebase keeps finding"
    (with-store [store {"a" 1 "b" 2}]
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Unknown range spec"
                            (s/scan-keys store {:reverse true})))
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Unknown range spec"
                            (s/scan-keys store {:form "a"})))
      (is (= ["a" "b"] (vec (s/scan-keys store {:reverse? false})))
          "correctly spelled keys still work"))))

(deftest range-spec-refuses-bad-chunk-size
  (testing ":chunk-size 0 silently returned an EMPTY range over a populated store"
    (with-store [store {"a" 1 "b" 2}]
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"chunk-size"
                            (s/scan-keys store {:chunk-size 0})))
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"chunk-size"
                            (s/scan-keys store {:chunk-size -5}))))))

(deftest range-spec-refuses-non-sequential-prefix
  (with-store [store {["a" 1] :x}]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"prefix"
                          (s/scan-keys store {:prefix "a"})))))

(deftest scan-over-a-direct-api-blob-names-the-key
  (testing "the raw failure was a byte-level codec message naming neither the
            key nor the cause"
    (with-store [store {"kv" 1}]
      ;; Arbitrary bytes are often VALID CBOR -- "not a konserve blob" decodes
      ;; to a string -- so the check has to be structural, not a codec failure.
      (s/put store "raw" (.getBytes "not a konserve blob" "UTF-8"))
      (let [e (try (doall (s/scan store)) nil (catch Exception e e))]
        (is (some? e))
        (is (re-find #"Direct API" (ex-message e)))
        (is (= "raw" (:key (ex-data e))) "and it says WHICH key")))))

(deftest migration-source-is-opened-read-only
  (testing "the docstring claims the source is never written; MDB_RDONLY makes
            LMDB enforce that rather than leaving it to convention"
    (let [from (tmp-path) to (tmp-path)]
      (try
        (make-v1-store! from {"a" 1})
        (let [before (.length (java.io.File. from "data.mdb"))]
          (mig/migrate-store! from to)
          (is (= before (.length (java.io.File. from "data.mdb")))
              "source file untouched"))
        (finally (delete-dir (File. from)) (delete-dir (File. to)))))))

(deftest migration-honours-versioned-flag
  (testing "omitting :versioned? from the marker made every migrated store
            reopen as unversioned regardless of intent"
    (let [from (tmp-path) to (tmp-path) to2 (tmp-path)]
      (try
        (make-v1-store! from {"a" 1})
        (mig/migrate-store! from to)
        (let [st (s/connect-store to)]
          (try (is (false? (:versioned? st)) "default is unversioned")
               (finally (s/release-store st))))
        (mig/migrate-store! from to2 :versioned? true)
        (let [st (s/connect-store to2)]
          (try (is (true? (:versioned? st)) "and the flag is honoured")
               (finally (s/release-store st))))
        (finally (delete-dir (File. from)) (delete-dir (File. to))
                 (delete-dir (File. to2)))))))

;;; Projection: Range picks rows, boring.nav picks columns

(defn- nav-store [path] (s/connect-store path :navigable? true))

(deftest project-agrees-with-decode
  (testing "the whole point is to skip materialisation, so it must return
            exactly what decoding and get-in would"
    (let [path (tmp-path) store (nav-store path)]
      (try
        (doseq [i (range 50)]
          (k/assoc store ["u" i] {:id i :profile {:address {:city (str "c" (mod i 5))}}}
                   {:sync? true}))
        (is (= (into {} (map (fn [[kk v]] [kk (get-in v [:profile :address :city])]))
                     (s/scan store {:prefix ["u"]}))
               (into {} (s/project store {:prefix ["u"]} [:profile :address :city]))))
        (is (= 50 (count (s/project store {:prefix ["u"]} [:id]))))
        (finally (s/release-store store) (delete-dir (File. path)))))))

(deftest project-honours-range-and-not-found
  (let [path (tmp-path) store (nav-store path)]
    (try
      (doseq [i (range 10)] (k/assoc store ["u" i] {:id i} {:sync? true}))
      (is (= [0 1 2] (mapv second (s/project store {:prefix ["u"] :limit 3} [:id]))))
      (is (= [::none] (distinct (map second (s/project store {:prefix ["u"] :limit 4}
                                                       [:no :such] ::none))))
          "an absent path yields the not-found value, not a throw")
      (is (= (reverse (range 10))
             (mapv second (s/project store {:prefix ["u"] :reverse? true} [:id])))
          "and it composes with direction")
      (finally (s/release-store store) (delete-dir (File. path))))))

(deftest project-refuses-a-non-navigable-store
  (testing "stringref blobs cannot be navigated at all. Silently falling back
            to decoding would make the entire point of the call vanish into a
            performance mystery, so it refuses."
    ;; Navigable is the DEFAULT now, so a non-navigable store must ask.
    (let [path (tmp-path) store (s/connect-store path :navigable? false)]
      (try
        (k/assoc store ["u" 1] {:id 1} {:sync? true})
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"navigable"
                              (doall (s/project store {:prefix ["u"]} [:id]))))
        (finally (s/release-store store) (delete-dir (File. path)))))))

(deftest project-is-reducible-like-any-range
  (let [path (tmp-path) store (nav-store path)]
    (try
      (doseq [i (range 20)] (k/assoc store ["u" i] {:id i} {:sync? true}))
      (is (= 190 (reduce (fn [acc [_ v]] (+ acc v)) 0
                         (s/project store {:prefix ["u"]} [:id]))))
      (is (= 20 (count (s/project store {:prefix ["u"]} [:id]))))
      (finally (s/release-store store) (delete-dir (File. path))))))

(deftest navigable-and-index-are-separate-decisions
  (testing ":index implies navigability, but navigability does not imply an
            index -- the +17% is stringref, the index frame is +1% on top"
    (let [p1 (tmp-path) p2 (tmp-path) p3 (tmp-path)]
      (try
        (let [plain (s/connect-store p1 :navigable? false)
              nav   (s/connect-store p2 :navigable? true)
              idx   (s/connect-store p3 :index 16)]
          (try
            (is (false? (:navigable? plain)))
            (is (true? (:navigable? nav)))
            (is (true? (:navigable? idx)) ":index implies :navigable?")
            ;; Repeated map keys are what stringref compresses, so the size
            ;; claim only holds for data that has them.
            (let [v {:rows (vec (for [i (range 40)]
                                  {:city "Berlin" :country "Germany"
                                   :status "active" :n i}))}]
              (doseq [st [plain nav idx]] (k/assoc st ["u" 1] v {:sync? true}))
              (is (< (alength ^bytes (s/get plain ["u" 1]))
                     (alength ^bytes (s/get nav ["u" 1])))
                  "stringref is smaller when strings actually repeat")
              (is (every? #(= v (k/get % ["u" 1] nil {:sync? true})) [plain nav idx])
                  "and all three round-trip identically"))
            ;; ...and it is a small net LOSS when they do not, which is worth
            ;; pinning: the choice is about the data, not a free win.
            (let [v {:id 1 :xs (vec (range 100))}]
              (doseq [st [plain nav]] (k/assoc st ["u" 2] v {:sync? true}))
              (is (>= (alength ^bytes (s/get plain ["u" 2]))
                      (alength ^bytes (s/get nav ["u" 2])))
                  "with nothing repeated, stringref costs rather than saves"))
            (finally (run! s/release-store [plain nav idx]))))
        (finally (run! #(delete-dir (File. %)) [p1 p2 p3]))))))

(deftest project-through-a-vector-index
  (testing "boring's Cursor answers `get` with an integer index as nil on a
            plain array -- a present element reported absent -- so a path
            through a vector silently produced the not-found value. `nth` is
            the accessor that works."
    (let [path (tmp-path) store (nav-store path)]
      (try
        (doseq [i (range 20)]
          (k/assoc store ["u" i]
                   {:id i :events (vec (for [j (range 10)] {:seq j :path (str "/p/" i "/" j)}))}
                   {:sync? true}))
        (is (= (mapv (fn [i] [["u" i] (str "/p/" i "/3")]) (range 20))
               (vec (s/project store {:prefix ["u"]} [:events 3 :path])))
            "an index step must reach the element, not fall through to not-found")
        (is (= (into {} (map (fn [[kk v]] [kk (get-in v [:events 3 :path])]))
                     (s/scan store {:prefix ["u"]}))
               (into {} (s/project store {:prefix ["u"]} [:events 3 :path])))
            "and agree with decode+get-in")
        (finally (s/release-store store) (delete-dir (File. path)))))))
