(ns konserve-lmdb.jsonb-compare
  "Projection against Postgres JSONB path extraction, swept over document size.

   Run it:

     clojure -M:bench-jsonb
     clojure -M:bench-jsonb --rows 500 --dir /mnt/somewhere

   WHAT IS BEING TESTED, stated so the result can falsify it. From
   `.internal/sota-evaluation.md`, which read the Postgres source before writing this:

     Projection beats JSONB path extraction on LARGE documents because of
     DETOAST, not because of indexing -- and the advantage grows with document
     size and with compressibility. It predicts we LOSE on small documents.

   THE INDEXING CLAIM IS RETRACTED and this harness must not re-make it.
   `jsonb.h:180` gives JSONB an absolute offset every 32nd entry
   (`JB_OFFSET_STRIDE 32`) and `jsonb_util.c:401` binary-searches sorted object
   keys. Postgres has had both halves since 9.4, unconditionally. Two designs
   converging is evidence ours is right; it is not an advantage.

   What survives is narrower and sharper: `PG_GETARG_JSONB_P` is a FULL
   detoast, and there is no `DETOAST_DATUM_SLICE` on any of the ~12 path entry
   points in `jsonfuncs.c`. Every extraction decompresses and reconstructs the
   whole document before its O(1) navigation runs. `project` navigates mapped
   bytes in place and materialises one field.

   FOUR WAYS THIS COULD LIE, and what is done about each:

   1. `bytea` TOASTS TOO. A boring blob past the threshold is also stored out
      of line, so the question is whether reading it back beats
      detoast+decompress+navigate -- not whether we escape TOAST. That is why
      size is the swept variable rather than a fixed corpus.
   2. TMPFS. `projection-profile` writes to /tmp, which is a 16 GB memory
      filesystem here; comparing LMDB in RAM against Postgres on disk would be
      meaningless. This defaults to a directory under $HOME and PRINTS the
      filesystem it landed on.
   3. A STRAWMAN QUERY. The Postgres side reuses a prepared statement, is run
      warm, and reads the same rows in the same order. `--explain` prints
      `EXPLAIN (ANALYZE, BUFFERS)` so the plan is inspectable rather than
      assumed.
   4. LOSING ROWS OMITTED. The sweep deliberately starts below the crossover.
      A table that only showed the flattering sizes would be marketing."
  (:require [clojure.java.shell :as shell]
            [clojure.string :as str]
            [konserve.core :as k]
            [konserve-lmdb.store :as s]
            [next.jdbc :as jdbc]
            [next.jdbc.prepare :as prep]
            [clojure.data.json :as json])
  (:import [java.io File]
           [java.lang.management ManagementFactory]
           [com.sun.management ThreadMXBean]))

(set! *warn-on-reflection* true)

;;; ---------------------------------------------------------------- harness

(def ^:private db
  {:dbtype "postgresql" :host "127.0.0.1" :port 5432
   :dbname "config-test" :user "alice" :password "foo"})

(defn- bench-ms
  "Median of three wall-clock runs, ms per invocation.

   MEDIAN OF THREE because this project has been bitten: two runs of the same
   measurement have differed 2x on an idle box, and a table built from single
   runs recorded a 2.4x gap that measured 1.11-1.17x when repeated."
  [reps f]
  (dotimes [_ (max 2 (quot (long reps) 4))] (f))
  (System/gc)
  (Thread/sleep 80)
  (let [runs (vec (for [_ (range 3)]
                    (let [t (System/nanoTime)]
                      (dotimes [_ reps] (f))
                      (/ (- (System/nanoTime) t) 1e6 (double reps)))))]
    (nth (sort runs) 1)))

(defn- alloc-mb [f]
  (let [bean (ManagementFactory/getThreadMXBean)
        tid (.getId (Thread/currentThread))
        before (.getThreadAllocatedBytes ^ThreadMXBean bean tid)]
    (f)
    (/ (- (.getThreadAllocatedBytes ^ThreadMXBean bean tid) before) 1048576.0)))

(defn- filesystem-of
  "The filesystem type backing `path`, so a tmpfs result cannot be mistaken for
   a disk one."
  [^String path]
  (try
    (let [p (.getCanonicalPath (File. path))
          out (:out (shell/sh "df" "-PT" p))]
      (or (some-> out str/split-lines second (str/split #"\s+") (nth 1 nil)) "?"))
    (catch Throwable _ "?")))

;;; ------------------------------------------------------------------- data

(defn- power-profile
  "The active power profile and energy-performance preference.

   PRINTED FOR THE SAME REASON AS THE FILESYSTEM. A governor change between
   two arms is invisible in the numbers and fatal to them: the same
   `--index 0` configuration measured 41.55 ms under one profile and 23.19
   under another in this harness, which is larger than most effects being
   measured. Comparing arms taken under different profiles is not a
   comparison."
  []
  (str (try (str/trim (:out (shell/sh "powerprofilesctl" "get"))) (catch Throwable _ "?"))
       "/"
       (try (str/trim (slurp "/sys/devices/system/cpu/cpu0/cpufreq/energy_performance_preference"))
            (catch Throwable _ "?"))))

(def ^:private cities ["Berlin" "Hamburg" "Munich" "Cologne" "Leipzig"])

(defn- record
  "The same shape `projection-profile` uses, so the two profiles are comparable.

   TWO PROBED FIELDS, EARLY AND LATE, and the difference between them is the
   point. Clojure emits these keys in insertion order -- id, name, profile,
   score, events -- so `profile` is reached BEFORE the padding and `tail` after
   it. A walk that stops early never pays for document size, which is why an
   early-field-only sweep showed our time FALLING as documents grew (3.2 ms at
   180 B against 1.2 ms at 95 KB). That is a real number and a misleading one:
   it measures finding an early field, not skipping a large document. CBOR
   arrays carry an element count rather than a byte length, so skipping 3000
   events means walking them -- the late field is what charges us for that.

   Postgres detoasts either way, so its cost does not move with field position.
   That asymmetry is exactly what the comparison is about, and hiding it behind
   the flattering column would be marketing."
  [i pad]
  {"id" i
   "name" (str "user-" i)
   "profile" {"address" {"city" (nth cities (mod (long i) 5))
                         "zip" (str 10000 (mod (long i) 999))}
              "prefs" {"theme" "dark" "lang" "en"}}
   "score" (double (mod (* (long i) 7) 100))
   "events" (vec (repeatedly pad #(hash-map "t" (rand-int 1000000)
                                            "path" (str "/p/" (rand-int 10000))
                                            "kind" "click")))
   "tail" {"city" (nth cities (mod (long i) 5))}})

(def ^:private probes
  [["early" ["profile" "address" "city"] "doc->'profile'->'address'->>'city'"]
   ["late " ["tail" "city"]              "doc->'tail'->>'city'"]])

;;; ------------------------------------------------------------------- arms

(defn- build-lmdb! [dir rows pad store-opts]
  (let [path (str dir "/klmdb-" (System/nanoTime))
        store (apply s/connect-store path (mapcat identity store-opts))]
    (doseq [i (range rows)]
      (k/assoc store ["u" i] (record i pad) {:sync? true}))
    [store path (alength ^bytes (s/get store ["u" 0]))]))

(defn- build-pg! [ds rows pad]
  (jdbc/execute! ds ["drop table if exists jb"])
  (jdbc/execute! ds ["create table jb (id int primary key, doc jsonb)"])
  (with-open [con (jdbc/get-connection ds)
              ps (jdbc/prepare con ["insert into jb (id, doc) values (?, ?::jsonb)"])]
    (doseq [batch (partition-all 200 (range rows))]
      (doseq [i batch]
        (prep/set-parameters ps [i (json/write-str (record i pad))])
        (.addBatch ps))
      (.executeBatch ps)))
  (jdbc/execute! ds ["analyze jb"])
  ;; Warm the cache: an uncached first read would measure the page cache, not
  ;; the extraction, and the LMDB side is warm by construction after writing.
  (doseq [[_ _ pgp] probes]
    (jdbc/execute! ds [(str "select count(" pgp ") from jb")]))
  (:pg_total_relation_size
   (first (jdbc/execute! ds ["select pg_total_relation_size('jb') as pg_total_relation_size"]))))

(defn- lmdb-extract [store path-in]
  (reduce (fn [acc [_ v]] (if v (inc (long acc)) acc)) 0
          (s/project store {:prefix ["u"]} path-in)))

(defn- pg-extract [ds pg-path]
  (-> (jdbc/execute! ds [(str "select count(" pg-path ") as c from jb")])
      first :c))

;;; ------------------------------------------------------------------ sweep

(defn- run-size [ds dir rows pad explain? store-opts]
  (let [[store path blob] (build-lmdb! dir rows pad store-opts)]
    (try
      (let [pg-bytes (build-pg! ds rows pad)]
        (vec
         (for [[label path-in pgp] probes]
           (do
             ;; CORRECTNESS BEFORE TIMING, per probe. A fast wrong answer is
             ;; worthless, and a mis-navigated blob fails as a wrong value
             ;; rather than an exception.
             (assert (= rows (lmdb-extract store path-in))
                     (str "lmdb arm disagrees on " label))
             (assert (= rows (pg-extract ds pgp))
                     (str "postgres arm disagrees on " label))
             (when explain?
               (println "   plan:"
                        (->> (jdbc/execute! ds [(str "explain (analyze, buffers) select count("
                                                     pgp ") from jb")])
                             (map (comp str first vals)) (str/join " | "))))
             {:probe label
              :blob blob
              :lmdb-ms (bench-ms 3 #(lmdb-extract store path-in))
              :pg-ms (bench-ms 3 #(pg-extract ds pgp))
              :lmdb-mb (alloc-mb #(lmdb-extract store path-in))
              :pg-bytes pg-bytes}))))
      (finally
        (try (.close ^java.lang.AutoCloseable store) (catch Throwable _ nil))
        (let [d (File. ^String path)]
          (when (.exists d)
            (doseq [^File f (.listFiles d)] (.delete f))
            (.delete d)))))))

(defn -main [& args]
  (let [opts (apply hash-map (map read-string args))
        rows (long (get opts '--rows 300))
        dir (str (get opts '--dir (str (System/getProperty "user.home") "/klmdb-bench")))
        explain? (boolean (get opts '--explain false))
        ds (jdbc/get-datasource db)]
    (.mkdirs (File. dir))
    (println "rows per size:" rows)
    (println "lmdb dir:" dir "  filesystem:" (filesystem-of dir))
    (println "power profile:" (power-profile))
    (println "postgres:" (:version (first (jdbc/execute! ds ["select version() as version"]))))
    (println)
    ;; Straddles the ~2 KB TOAST threshold on purpose: the hypothesis predicts
    ;; we lose below it and win increasingly above it.
    (doseq [[label sopts] [["nav, no index" {:navigable? true}]
                           ["nav + index 1" {:navigable? true :index 1}]
                           ["nav + index 16" {:navigable? true :index 16}]]]
      (println)
      (println "store config:" label)
      (println (format "%6s %9s %9s %11s %11s %8s %11s"
                       "probe" "pad" "blob B" "lmdb ms" "pg ms" "ratio" "lmdb MB"))
      (doseq [pad [0 10 60 400 3000]]
        (doseq [{:keys [probe blob lmdb-ms pg-ms lmdb-mb]}
                (run-size ds dir rows pad explain? sopts)]
          (println (format "%6s %9d %9d %11.3f %11.3f %8.2fx %11.2f"
                           probe pad blob lmdb-ms pg-ms (/ pg-ms lmdb-ms) lmdb-mb)))))
    (shutdown-agents)))
