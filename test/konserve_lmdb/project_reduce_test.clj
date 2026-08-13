(ns konserve-lmdb.project-reduce-test
  "`fold` against `project`, on every spec both of them accept.

   `fold` exists to be faster, which means it re-implements what `project`
   already does: the range walk, the chunk stitching, the path descent, the
   bounds. Three of those have failure modes that return a PLAUSIBLE WRONG
   ANSWER rather than an error -- a chunk boundary that drops a row, a reverse
   scan that never terminates, a path step that reads an array index as a map
   key. None of them would be caught by testing `fold` alone.

   So almost every test here is a comparison: the same store, the same spec,
   `fold` against `reduce` over `project`. `project` is the reference because it
   is the older path and it is exercised by the range suite independently."
  (:require [clojure.test :refer [deftest is testing]]
            [konserve.core :as k]
            [konserve-lmdb.store :as s])
  (:import [java.io File]
           [java.util UUID]))

(defn- tmp-path [] (str "/tmp/klmdb-fold-" (UUID/randomUUID)))

(defn- delete-dir [^File dir]
  (when (.exists dir)
    (doseq [^File f (.listFiles dir)] (.delete f))
    (.delete dir)))

(defmacro with-store [[sym & opts] & body]
  `(let [path# (tmp-path)
         ~sym (s/connect-store path# ~@opts)]
     (try ~@body
          (finally (s/release-store ~sym) (delete-dir (File. ^String path#))))))

;; Over the 512-row chunk size, so the stitching is actually exercised.
(def ^:private n-rows 1300)

(def ^:private cities ["Berlin" "Hamburg" "Munich" "Cologne" "Leipzig"])

(defn- row [i]
  {:id i
   :city (nth cities (mod (long i) 5))
   :tags [(str "a" i) (str "b" i)]
   :nested {:deep {:n (* 2 (long i))}}})

(defn- fill! [store n]
  (doseq [i (range n)] (k/assoc store ["u" i] (row i) {:sync? true}))
  store)

(defn- via-project
  "The reference: the same rows, the same path, through the older path."
  ([store spec path] (via-project store spec path nil))
  ([store spec path not-found]
   (reduce (fn [acc [kk v]] (conj acc [kk v]))
           []
           (s/project store (dissoc spec :keys?) path not-found))))

(defn- via-fold [store spec path]
  (s/project-reduce store spec [path] (fn [acc kk [v]] (conj acc [kk v])) []))

(defn- agree?
  "fold and project must produce the same pairs, in the same order."
  [store spec path]
  (= (via-project store spec path) (via-fold store spec path)))

;;; Agreement

(deftest fold-agrees-with-project-across-specs
  (with-store [store :navigable? true]
    (fill! store n-rows)
    (doseq [[label spec] [["whole prefix"      {:prefix ["u"]}]
                          ["reverse"           {:prefix ["u"] :reverse? true}]
                          ["limit inside one chunk"  {:prefix ["u"] :limit 10}]
                          ["limit across chunks"     {:prefix ["u"] :limit 900}]
                          ["limit past the end"      {:prefix ["u"] :limit 99999}]
                          ["limit 1"           {:prefix ["u"] :limit 1}]
                          ["reverse + limit"   {:prefix ["u"] :reverse? true :limit 700}]
                          ["small chunks"      {:prefix ["u"] :chunk-size 7}]
                          ["chunk of 1"        {:prefix ["u"] :chunk-size 1 :limit 40}]
                          ["key-pred"          {:prefix ["u"]
                                                :key-pred (fn [kk] (even? (second kk)))}]
                          ["key-pred + limit"  {:prefix ["u"] :limit 50
                                                :key-pred (fn [kk] (even? (second kk)))}]
                          ["key-pred rejecting everything"
                           {:prefix ["u"] :key-pred (constantly false)}]
                          ["from/to"           {:from ["u" 10] :to ["u" 900]}]
                          ["from only"         {:from ["u" 1200]}]]]
      (testing label
        (is (agree? store spec [:city]) label)))))

(deftest fold-agrees-on-paths-of-every-shape
  (with-store [store :navigable? true]
    (fill! store 200)
    (doseq [path [[:city]
                  [:id]
                  [:nested]
                  [:nested :deep]
                  [:nested :deep :n]
                  [:tags]
                  [:tags 0]
                  [:tags 1]]]
      (testing (pr-str path)
        (is (agree? store {:prefix ["u"]} path) (pr-str path))))))

(deftest fold-agrees-on-absent-fields
  (testing "an absent path is not-found, not an error -- a scan over documents
            of different shapes is the normal case."
    (with-store [store :navigable? true]
      (doseq [i (range 100)]
        (k/assoc store ["u" i] (if (even? i) (row i) {:id i}) {:sync? true}))
      (is (agree? store {:prefix ["u"]} [:city]))
      (is (agree? store {:prefix ["u"]} [:nested :deep :n]))
      (is (agree? store {:prefix ["u"]} [:tags 1]))
      (testing "and an out-of-range index is absent, not an exception"
        (is (agree? store {:prefix ["u"]} [:tags 9])))
      (testing "with an explicit not-found"
        (is (= (via-project store {:prefix ["u"]} [:city] :none)
               (s/project-reduce store {:prefix ["u"]} [[:city]]
                                 (fn [acc kk [v]] (conj acc [kk v])) [] :none)))))))

(deftest fold-agrees-on-an-empty-range
  (with-store [store :navigable? true]
    (fill! store 20)
    (is (agree? store {:prefix ["nothing"]} [:city]))
    (is (= 0 (s/project-reduce store {:prefix ["nothing"]} [[:city]] (fn [a _ _] (inc a)) 0)))))

;;; The parts project does not have

(deftest keys-false-drops-the-key-argument
  (with-store [store :navigable? true]
    (fill! store n-rows)
    (let [with-keys (s/project-reduce store {:prefix ["u"]} [[:city]]
                                      (fn [acc _ [v]] (update acc v (fnil inc 0))) {})
          without (s/project-reduce store {:prefix ["u"] :keys? false} [[:city]]
                                    (fn [acc [v]] (update acc v (fnil inc 0))) {})]
      (is (= with-keys without) "the aggregate is the same either way")
      (is (= n-rows (reduce + (vals without)))))))

(deftest reduced-stops-the-scan
  (with-store [store :navigable? true]
    (fill! store n-rows)
    (testing "inside the first chunk"
      (is (= 5 (s/project-reduce store {:prefix ["u"]} [[:city]]
                                 (fn [acc _ _] (if (>= (long acc) 5) (reduced acc) (inc acc)))
                                 0))))
    (testing "ACROSS a chunk boundary, which is where a hand-rolled fold gets it
              wrong: clojure.core/reduce unwraps a reduced, so a fold that
              delegated per chunk would lose the stop signal and keep scanning"
      (is (= 700 (s/project-reduce store {:prefix ["u"]} [[:city]]
                                   (fn [acc _ _] (if (>= (long acc) 700) (reduced acc) (inc acc)))
                                   0))))
    (testing "immediately"
      (is (= :stop (s/project-reduce store {:prefix ["u"]} [[:city]]
                                     (fn [_ _ _] (reduced :stop)) 0))))))

(deftest fold-counts-every-row-once
  (testing "the chunk stitching, stated as a count rather than as a comparison --
            a resume that overlaps by one row would double-count and a resume
            that skips one would undercount, and both look like plausible
            aggregates."
    (with-store [store :navigable? true]
      (fill! store n-rows)
      (doseq [c [1 2 7 511 512 513 5000]]
        (is (= n-rows (s/project-reduce store {:prefix ["u"] :chunk-size c} [[:id]]
                                        (fn [acc _ _] (inc (long acc))) 0))
            (str "chunk-size " c))
        (is (= (reduce + (range n-rows))
               (s/project-reduce store {:prefix ["u"] :chunk-size c} [[:id]]
                                 (fn [acc _ [v]] (+ (long acc) (long v))) 0))
            (str "chunk-size " c " -- and each row exactly once"))))))

;;; Refusals

(deftest fold-refuses-an-unnavigable-store
  (testing "a stringref store must refuse rather than silently decode -- a
            silent fallback would make the whole point of the call disappear
            into a performance mystery. Note the explicit :navigable? false: a
            NEW store is navigable by default."
    (with-store [store :navigable? false]
      (k/assoc store ["u" 1] (row 1) {:sync? true})
      (is (thrown? clojure.lang.ExceptionInfo
                   (s/project-reduce store {:prefix ["u"]} [[:city]] (fn [a _ _] a) 0))))))

(deftest fold-refuses-a-misspelled-spec-key
  (with-store [store :navigable? true]
    (fill! store 10)
    (is (thrown? clojure.lang.ExceptionInfo
                 (s/project-reduce store {:prefix ["u"] :revrese? true} [[:city]]
                                   (fn [a _ _] a) nil))
        "a misspelled key must be refused, not silently ignored")
    (testing ":keys? is a real spec key and must be accepted"
      (is (= 10 (s/project-reduce store {:prefix ["u"] :keys? false} [[:city]]
                                  (fn [a _] (inc (long a))) 0))))))

;;; Versioned mode

(deftest fold-on-a-versioned-store-agrees-with-project
  (testing "correct but not fast -- dedupe cannot run inside the transaction, so
            this falls back to reducing over project. The answer must still be
            identical, including tombstones and multiple versions."
    (with-store [store :navigable? true :versioned? true]
      (dotimes [pass 2]
        (doseq [i (range 600)]
          (k/assoc store ["u" i] (assoc (row i) :pass pass) {:sync? true})))
      (doseq [i (range 0 600 3)] (k/dissoc store ["u" i] {:sync? true}))
      (is (agree? store {:prefix ["u"]} [:city]))
      (is (agree? store {:prefix ["u"] :reverse? true} [:city]))
      (is (agree? store {:prefix ["u"] :limit 50} [:city]))
      (testing "and the newest version is the one that is read"
        (is (= #{1} (s/project-reduce store {:prefix ["u"] :keys? false} [[:pass]]
                                      (fn [acc [v]] (conj acc v)) #{})))))))

;;; Several paths at once

(deftest several-paths-agree-with-several-projections
  (testing "the reason for taking a vector of paths: one scan where a
            single-path call needs one scan per field. The answer must be
            identical to projecting each field separately and zipping."
    (with-store [store :navigable? true]
      (fill! store 300)
      (doseq [paths [[[:city]]
                     [[:city] [:id]]
                     [[:city] [:id] [:nested :deep :n]]
                     [[:tags 0] [:tags 1] [:city] [:id]]]]
        (let [columns (mapv #(into {} (s/project store {:prefix ["u"]} %)) paths)
              expected (mapv (fn [i]
                               [["u" i] (mapv #(get % ["u" i]) columns)])
                             (range 300))
              got (s/project-reduce store {:prefix ["u"]} paths
                                    (fn [acc k vs] (conj acc [k vs])) [])]
          (is (= expected got) (pr-str paths))
          (is (every? #(= (count paths) (count (second %))) got)
              "one entry per path, in order"))))))

(deftest a-path-absent-from-some-documents-is-not-found-per-path
  (testing "heterogeneous documents are the ordinary case, not an error: each
            path reports independently, so a row that has one field and not the
            other still contributes the one it has."
    (with-store [store :navigable? true]
      (doseq [i (range 100)]
        (k/assoc store ["u" i]
                 (cond-> {:id i}
                   (even? i) (assoc :city "Berlin")
                   (zero? (mod i 3)) (assoc :revenue 10.0))
                 {:sync? true}))
      (let [rows (s/project-reduce store {:prefix ["u"]} [[:city] [:revenue]]
                                   (fn [acc _ vs] (conj acc vs)) []
                                   :missing)]
        (is (= 100 (count rows)))
        (is (= 50 (count (remove #(= :missing (first %)) rows))) "cities present")
        (is (= 34 (count (remove #(= :missing (second %)) rows))) "revenues present")
        (testing "and an aggregate can simply skip what is absent"
          (is (= 340.0 (s/project-reduce store {:prefix ["u"] :keys? false}
                                         [[:revenue]]
                                         (fn [acc [r]] (if (= :missing r) acc (+ acc r)))
                                         0.0 :missing))))))))

(deftest paths-must-be-a-vector-of-paths
  (testing "`[:city]` is one path of one step and `[[:city]]` is a vector of one
            path -- nothing in the data tells them apart, so passing the first
            where the second is meant must be refused rather than walked as
            steps :c, :i, :t ..."
    (with-store [store :navigable? true]
      (fill! store 10)
      (doseq [bad [[:city] [] nil :city [[:city] :revenue]]]
        (is (thrown? clojure.lang.ExceptionInfo
                     (s/project-reduce store {:prefix ["u"]} bad (fn [a _ _] a) 0))
            (str "must refuse " (pr-str bad)))))))

(deftest several-paths-obey-reduced-and-limit
  (with-store [store :navigable? true]
    (fill! store n-rows)
    (is (= 700 (s/project-reduce store {:prefix ["u"]} [[:city] [:id]]
                                 (fn [acc _ _] (if (>= (long acc) 700) (reduced acc) (inc acc)))
                                 0)))
    (is (= 40 (s/project-reduce store {:prefix ["u"] :limit 40} [[:city] [:id]]
                                (fn [acc _ _] (inc (long acc))) 0)))))
