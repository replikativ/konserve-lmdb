(ns konserve-lmdb.allocation-test
  "Bytes allocated per row, asserted as a ceiling.

   THIS EXISTS BECAUSE THE SAME REGRESSION HAPPENED TWICE. The zero-copy read
   path is invisible to every other kind of test: copying a whole 32 KB blob
   out of LMDB's mapping and then reading one field from the copy returns the
   IDENTICAL answer to reading the field off the mapping. Only the allocation
   differs, by 5x, and it scales with document size -- the one axis these paths
   exist to be flat on.

   Both times it came back through `blob-bytes`, which copies and does not say
   so at the call site. The second time I reintroduced it while believing I had
   just removed it, in the same session, having written the docstring claiming
   the copy was gone.

   The ceilings are deliberately loose. They are not performance targets; they
   are a tripwire for a whole-document copy sneaking back into a path that
   should touch one field. A row here is 32 KB, so a copying implementation
   lands near 40 000 B/row and a reading one near 8 000."
  (:require [clojure.test :refer [deftest is testing]]
            [konserve.core :as k]
            [konserve-lmdb.store :as s])
  (:import [java.io File]
           [java.util UUID]
           [com.sun.management ThreadMXBean]))

(def ^:private ^ThreadMXBean tmx
  (java.lang.management.ManagementFactory/getThreadMXBean))

(defn- allocated ^long []
  (.getThreadAllocatedBytes tmx (.getId (Thread/currentThread))))

(defn- per-row
  "Bytes allocated per row by `f`, after a warm-up pass so JIT and class
   loading are not counted."
  ^double [rows f]
  (f)
  (System/gc)
  (Thread/sleep 50)
  (let [before (allocated)]
    (f)
    (/ (- (allocated) before) (double rows))))

(def ^:private n-rows 200)

(defn- big-doc [i]
  {:id i
   :title (str "document number " i)
   ;; ~32 KB of body, so a whole-blob copy is unmistakable against reading
   ;; one field
   :body (apply str (repeat 800 (str "lorem ipsum dolor sit amet " (mod i 7) " ")))})

(defmacro ^:private with-loaded-store [[sym] & body]
  `(let [path# (str "/tmp/klmdb-alloc-" (UUID/randomUUID))
         ~sym (s/connect-store path# :navigable? true)]
     (try
       (doseq [i# (range n-rows)]
         (k/assoc ~sym ["d" i#] (big-doc i#) {:sync? true}))
       ~@body
       (finally
         (s/release-store ~sym)
         (doseq [^File f# (.listFiles (File. path#))] (.delete f#))
         (.delete (File. path#))))))

(deftest reading-one-field-does-not-allocate-the-whole-document
  (with-loaded-store [store]
    (let [blob (alength ^bytes (#'s/current-value-bytes store ["d" 0]))]
      (is (> blob 20000) "the fixture must be big enough for a copy to show")
      (testing "project reads a field off the mapping"
        (let [b (per-row n-rows #(count (into [] (s/project store {:prefix ["d"]} [:id]))))]
          (is (< b 20000)
              (str "project allocated " (long b) " B/row against a ~" blob
                   " B document; a whole-blob copy is back"))))
      (testing "project-reduce likewise"
        (let [b (per-row n-rows #(s/project-reduce store {:prefix ["d"] :keys? false}
                                                   [[:id]] (fn [a [v]] (+ (long a) (long v))) 0))]
          (is (< b 20000)
              (str "project-reduce allocated " (long b) " B/row"))))
      (testing "and k/keys reads metadata off the mapping -- this is the one
                that regressed, twice"
        (let [b (per-row n-rows #(count (k/keys store {:sync? true})))]
          (is (< b 20000)
              (str "k/keys allocated " (long b) " B/row against a ~" blob
                   " B document; `store-decode-meta` is copying the blob "
                   "before decoding its metadata")))))))

(deftest scan-does-allocate-the-document-and-that-is-correct
  (testing "the control. `scan` returns whole values, so it MUST materialise
            them -- if this one were also under the ceiling the others would
            prove nothing, because it would mean the fixture is too small for a
            copy to be visible at all."
    (with-loaded-store [store]
      (let [b (per-row n-rows #(count (into [] (s/scan store {:prefix ["d"]}))))]
        (is (> b 20000)
            (str "scan allocated only " (long b) " B/row; the fixture is not "
                 "large enough for these tests to detect a copy"))))))
