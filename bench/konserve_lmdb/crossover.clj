(ns konserve-lmdb.crossover
  "WHERE THE CURVES CROSS. One knob: how many CBOR items sit before the probed
   field. Everything else is held still.

     clojure -M:bench-crossover
     clojure -M:bench-crossover --rows 200

   THE MODEL THIS TESTS, so it can be falsified rather than illustrated:

   1. boring UNINDEXED is LINEAR in items-before-target. A CBOR container
      carries an element COUNT, not a byte length, so stepping past a value is
      a structural walk of its subtree. Predicted slope ~4-5 ns/item.

   2. boring INDEXED is FLAT. A node's anchors are entry boundaries, so the
      walk is replaced by a jump -- at a fixed cost of one frame parse
      (measured 1.25 us, 1290 B) plus a few random accesses.

   3. Predicted crossing at 250-300 items: below it the parse costs more than
      the walk it saves, above it the index wins linearly.

   4. POSTGRES IS LINEAR IN DOCUMENT SIZE WHATEVER THE FIELD POSITION, because
      `PG_GETARG_JSONB_P` is a full detoast -- there is no
      `DETOAST_DATUM_SLICE` on any of the 12 path entry points in
      `jsonfuncs.c` (checked against REL_14_18, the server version here). Its
      NAVIGATION is not the issue and should not be presented as one: jsonb
      binary-searches sorted object keys (`jsonb_util.c:404-454`) and stores an
      absolute offset in every 32nd JEntry (`JB_OFFSET_STRIDE`), which is our
      own stride trade-off arrived at independently -- their comment gives the
      same reason we did, compressibility against random access.

      The structural difference is not the index. It is that a JEntry array
      stores LENGTHS, so stepping over a value is a pointer add for them and a
      subtree walk for us; and that they must materialise the whole document
      before any of it, while we read it in place.

   5. So below the TOAST threshold (~2 KB) Postgres has no detoast to pay and
      should win or draw, and above it its cost grows with size while indexed
      boring's does not.

   WHAT WOULD FALSIFY THE MODEL: an unindexed slope far from 4-5 ns/item; an
   indexed curve that is not flat (something is still walking); a crossing far
   from the predicted few hundred items."
  (:require [clojure.java.shell :as shell]
            [clojure.string :as str]
            [boring.core :as boring]
            [boring.nav :as nav]
            [next.jdbc :as jdbc]
            [next.jdbc.prepare :as prep]
            [clojure.data.json :as json])
  (:import [java.lang.management ManagementFactory]
           [com.sun.management ThreadMXBean]))

(set! *warn-on-reflection* true)

(def ^:private db
  {:dbtype "postgresql" :host "127.0.0.1" :port 5432
   :dbname "config-test" :user "alice" :password "foo"})

(defn- power-profile []
  (str (try (str/trim (:out (shell/sh "powerprofilesctl" "get"))) (catch Throwable _ "?"))
       "/"
       (try (str/trim (slurp "/sys/devices/system/cpu/cpu0/cpufreq/energy_performance_preference"))
            (catch Throwable _ "?"))))

;;; -------------------------------------------------------------------- data

(defn record
  "`k` DISTINCT STRINGS before the target field, and that is the whole knob.

   Strings rather than integers on purpose: a vector of ints can be encoded as
   an RFC 8746 typed array, which is one item to skip whatever its length --
   that would make the unindexed arm flat and the experiment would measure
   nothing. Distinct rather than repeated so a stringref namespace cannot
   collapse them either. One item each, so items-before-target is `k` plus a
   small constant."
  [i k]
  {"pad" (vec (for [j (range k)] (str "s" i "-" j)))
   "tail" {"city" "Berlin"}})

(def path ["tail" "city"])

;;; -------------------------------------------------------------------- arms

(defn- scan-boring ^long [bs opts rows]
  (let [c (nav/cursor (nav/source (nth bs 0) opts) 0)]
    (loop [i 0 n 0]
      (if (= i (long rows))
        n
        (let [c (nav/re-point! c (nth bs i))
              o (nav/walk-from c (nav/root-offset c) path)]
          (recur (inc i) (if (string? (nav/value-at c o)) (inc n) n)))))))

(defn- us-per-row [reps rows f]
  (dotimes [_ (max 20 (quot (long reps) 2))] (f))
  (System/gc) (Thread/sleep 80)
  (nth (sort (for [_ (range 5)]
               (let [t (System/nanoTime)]
                 (dotimes [_ reps] (f))
                 (/ (- (System/nanoTime) t) 1000.0 (double reps) (double rows)))))
       2))

(defn- alloc-per-row [rows f]
  (let [b (ManagementFactory/getThreadMXBean)
        tid (.getId (Thread/currentThread))
        before (.getThreadAllocatedBytes ^ThreadMXBean b tid)]
    (dotimes [_ 10] (f))
    (/ (- (.getThreadAllocatedBytes ^ThreadMXBean b tid) before) (* 10.0 (long rows)))))

(defn- build-pg! [ds rows k]
  (jdbc/execute! ds ["drop table if exists xo"])
  (jdbc/execute! ds ["create table xo (id int primary key, doc jsonb)"])
  (with-open [con (jdbc/get-connection ds)
              ps (jdbc/prepare con ["insert into xo (id, doc) values (?, ?::jsonb)"])]
    (doseq [batch (partition-all 200 (range rows))]
      (doseq [i batch]
        (prep/set-parameters ps [i (json/write-str (record i k))])
        (.addBatch ps))
      (.executeBatch ps)))
  (jdbc/execute! ds ["analyze xo"])
  (jdbc/execute! ds ["select count(doc->'tail'->>'city') from xo"])
  ;; Whether the datum is actually out of line, which is the thing the model
  ;; says decides Postgres' fixed cost. Reported rather than assumed.
  (-> (jdbc/execute! ds ["select pg_column_size(doc) as sz from xo limit 1"])
      first :sz))

(defn- pg-server-us
  "Postgres' own Execution Time per row, in us. The JDBC round trip is not a
   property of jsonb and floors at ~14 ms in this harness, which would swamp
   everything being measured here."
  [ds rows]
  (let [q "explain (analyze, buffers, format text) select count(doc->'tail'->>'city') from xo"
        run (fn [] (let [txt (->> (jdbc/execute! ds [q])
                                  (map (comp str first vals)) (str/join "\n"))]
                     (if-let [m (re-find #"Execution Time: ([0-9.]+) ms" txt)]
                       (* 1000.0 (/ (Double/parseDouble (second m)) (double rows)))
                       Double/NaN)))]
    (dotimes [_ 1] (run))
    (nth (sort (repeatedly 3 run)) 1)))

;;; ------------------------------------------------------------------- sweep

(defn -main [& args]
  (let [opts (apply hash-map (map read-string args))
        rows (long (get opts '--rows 200))
        ds (jdbc/get-datasource db)]
    (println "rows:" rows "  power profile:" (power-profile))
    (println "postgres:" (:version (first (jdbc/execute! ds ["select version() as version"]))))
    (println)
    (println (format "%8s %9s %9s %11s %11s %11s %9s %10s"
                     "items k" "blob B" "pg size" "plain us" "indexed us" "pg srv us"
                     "idx gain" "idx B/row"))
    (println "  items k = distinct strings before the probed field, one CBOR item each")
    ;; RESOLUTION WHERE THE ANSWER IS. The model predicts the crossing in the
    ;; low hundreds of items, so the grid is dense there and coarse outside it
    ;; -- a log sweep would put three points across the whole interesting band.
    (doseq [k [0 32 96 160 224 288 384 512 1024 2048 8192]]
      (let [vs (mapv #(record % k) (range rows))
            plain {:stringref false}
            bp (mapv #(boring/encode % plain) vs)
            bi (mapv #(boring/encode-indexed % {:index 16 :stringref false}) vs)
            pg-size (build-pg! ds rows k)]
        (assert (= rows (scan-boring bp plain rows)) "plain arm")
        (assert (= rows (scan-boring bi plain rows)) "indexed arm")
        ;; A FIXED WORK BUDGET, not a fixed rep count. The unindexed arm walks
        ;; `k` items per row, so `reps` had to fall with `k` or the sweep never
        ;; finishes -- the first version used `4000/(k+1)`, which at k=0 is
        ;; 4000 reps x 200 rows x 5 runs x 2 arms and ran for hours without
        ;; emitting a line. This holds reps x rows x k roughly constant, with a
        ;; ceiling so the cheap end still gets a warm JIT rather than 10 000
        ;; pointless reps.
        (let [reps (max 3 (min 200 (quot 20000000 (* rows (max 1 k)))))
              p (us-per-row reps rows #(scan-boring bp plain rows))
              i (us-per-row reps rows #(scan-boring bi plain rows))]
          (println (format "%8d %9d %9d %11.3f %11.3f %11.3f %8.2fx %10.0f"
                           k (alength ^bytes (nth bp 0)) pg-size
                           p i (pg-server-us ds rows) (/ p i)
                           (alloc-per-row rows #(scan-boring bi plain rows)))))))
    (shutdown-agents)))
