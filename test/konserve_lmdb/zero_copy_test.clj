(ns konserve-lmdb.zero-copy-test
  "`project` navigates LMDB's mapping instead of a copy of it.

   `scan-chunk` returns pairs that outlive its read transaction, so without a
   row-fn the value has to be copied out -- 24 us of the 26 us it cost to project
   one field from a 245 KB blob. A row-fn runs while the mapping is still valid,
   so only the finished value escapes.

   The safety property is what makes that acceptable, and it is asserted here
   rather than argued: the source is bound to the scan's arena, so retaining it
   and reading afterwards raises IllegalStateException at the point of misuse.
   An UNBOUND segment would instead read freed pages -- silently, or as a
   SIGSEGV that no test can catch."
  (:require [clojure.test :refer [deftest is testing use-fixtures]]
            [konserve.core :as k]
            [konserve-lmdb.store :as s]
            [konserve-lmdb.native :as n]
            [konserve-lmdb.keys :as kk]))

(def ^:dynamic *store* nil)

(defn- with-store [f]
  (let [path (str "/tmp/klmdb-zc-" (System/nanoTime))
        store (s/connect-store path :navigable? true)]
    (try (binding [*store* store] (f))
         (finally
           (s/release-store store)
           (doseq [^java.io.File x (.listFiles (java.io.File. path))] (.delete x))
           (.delete (java.io.File. path))))))

(use-fixtures :each with-store)

(defn- record [i pad]
  {:id i :name (str "user-" i)
   :profile {:address {:city (nth ["Berlin" "Hamburg" "Munich"] (mod (long i) 3))
                       :zip (str 10000 i)}}
   :tags (vec (repeat pad "filler"))})

(deftest project-agrees-with-decoding-across-blob-sizes
  (testing "the row-fn path must answer exactly as decoding the copy does --
            at sizes below and well above anything that fits a single page"
    ;; A PREFIX PER CASE. Sharing ["u" i] across cases left the 50-record rounds'
    ;; keys behind for the 20-record one, so the count assertion failed on
    ;; leftovers rather than on anything the row-fn did.
    (doseq [[pfx n pad] [["a" 50 0] ["b" 50 40] ["c" 20 2000]]]
      (doseq [i (range n)] (k/assoc *store* [pfx i] (record i pad) {:sync? true}))
      (let [projected (into {} (s/project *store* {:prefix [pfx]} [:profile :address :city]))
            decoded (into {} (map (fn [[kx v]] [kx (get-in v [:profile :address :city])]))
                          (s/scan *store* {:prefix [pfx]}))]
        (is (= n (count projected)) (str "pad " pad ": every key projected"))
        (is (= decoded projected) (str "pad " pad ": projection must equal decode+get-in"))))))

(deftest project-handles-absent-paths-and-vector-steps
  (doseq [i (range 10)] (k/assoc *store* ["u" i] (record i 3) {:sync? true}))
  (is (= #{::none} (set (vals (into {} (s/project *store* {:prefix ["u"]}
                                                  [:profile :nope] ::none)))))
      "an absent path yields the not-found value, not a raw blob")
  (is (= #{"filler"} (set (vals (into {} (s/project *store* {:prefix ["u"]} [:tags 0])))))
      "an integer step indexes a vector"))

(deftest a-retained-source-fails-loudly-rather-than-reading-freed-pages
  (testing "THE property that makes the row-fn safe. A row-fn that keeps its
            source and reads it after the scan must raise, not return garbage."
    (doseq [i (range 5)] (k/assoc *store* ["u" i] (record i 0) {:sync? true}))
    (let [escaped (atom nil)
          lo (kk/tuple-prefix ["u"])
          hi (kk/prefix-upper-bound lo)]
      ;; the row-fn deliberately smuggles the source out
      (n/scan-chunk (:env *store*)
                    {:start lo :end hi :limit 1000 :values? true
                     :row-fn (fn [_ src] (reset! escaped src) :ok)})
      (is (some? @escaped) "the row-fn did run and did capture a source")
      (is (thrown? IllegalStateException
                   ;; any read through the escaped source, after the scan's
                   ;; arena has closed
                   (.at ^org.replikativ.boring.ByteSource @escaped 0))
          "reading a retained source after the scan must raise"))))

(deftest a-row-fn-sees-every-row-and-only-the-rows-in-range
  (doseq [i (range 25)] (k/assoc *store* ["u" i] (record i 0) {:sync? true}))
  (k/assoc *store* ["z" 0] (record 99 0) {:sync? true})
  (let [lo (kk/tuple-prefix ["u"])
        hi (kk/prefix-upper-bound lo)
        seen (atom 0)]
    (n/scan-chunk (:env *store*)
                  {:start lo :end hi :limit 1000 :values? true
                   :row-fn (fn [_ _] (swap! seen inc) :x)})
    (is (= 25 @seen) "the row outside the prefix must not be visited")))
