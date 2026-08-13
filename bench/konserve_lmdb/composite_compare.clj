(ns konserve-lmdb.composite-compare
  "The COMPOSITE query: narrow by an indexed field, then project a field that
   is not indexed. Against Postgres JSONB with an expression index doing the
   same narrowing.

     clojure -M:bench-composite
     clojure -M:bench-composite --rows 20000 --pad 400

   WHY THIS SHAPE. `.internal/sota-evaluation.md` scopes the claim to exactly this and
   no wider:

     We make \"I did not index that field\" affordable. For indexed fields
     everyone is O(log n). For non-indexed fields, Postgres and MongoDB must
     materialise the document; projection reads it out of the mmap without
     building it.

   A full-scan projection benchmark measures the least favourable framing for
   BOTH sides -- nobody scans a million rows to answer a query. Narrowing first
   is what a real system does, and it is where the claim is honest: the index
   does the selection, and projection makes the remainder cheap.

   THE NARROWING NEEDS NO SECONDARY INDEX HERE, which is the point worth
   noticing. LMDB is an ORDERED store, so putting the important field in the
   key -- `[\"ev\" bucket i]` -- makes narrowing a prefix range scan over the
   primary keyspace. No second write, no dual-write skew, no reindex-on-crash
   story. A genuine secondary index (a second field, `[\"idx\" attr value pk]`)
   still costs an extra put, but it lands in the SAME LMDB write transaction as
   the data, which is a consistency property a separate index store cannot
   offer.

   WHAT WOULD MAKE THIS DISHONEST:

   - Postgres without an index on the narrowing field. That is a strawman and
     the expression index is created and ANALYZEd below; `--explain` prints the
     plan so it can be confirmed to be used rather than assumed.
   - Comparing a warm mmap against a cold buffer cache. Both sides are warmed.
   - Quoting the ratio without the selectivity. A query returning 10 of 20000
     rows is a different claim from one returning half of them, so selectivity
     is printed and swept."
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

(def ^:private db
  {:dbtype "postgresql" :host "127.0.0.1" :port 5432
   :dbname "config-test" :user "alice" :password "foo"})

(defn- bench-ms [reps f]
  (dotimes [_ (max 2 (quot (long reps) 4))] (f))
  (System/gc) (Thread/sleep 80)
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

(defn- fs-of [^String path]
  (try (-> (:out (shell/sh "df" "-PT" (.getCanonicalPath (File. path))))
           str/split-lines second (str/split #"\s+") (nth 1))
       (catch Throwable _ "?")))

;;; -------------------------------------------------------------------- data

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

(defn- dom-node
  "A DOM-ish subtree: deep recursive nesting, small heterogeneous containers."
  [depth breadth i]
  {"tag" (nth ["div" "span" "p" "a" "li" "section"] (mod i 6))
   "attrs" {"class" (str "c-" (mod i 40)) "id" (str "n-" i)}
   "text" (when (zero? (mod i 3)) (str "content fragment " i))
   "children" (if (zero? depth) []
                  (vec (for [j (range breadth)]
                         (dom-node (dec depth) breadth (+ (* i 7) j)))))})

(defn- record
  "A crawled page: URL, headers, a DOM tree, and the extracted field a crawl
   would actually query.

   ACROSS BLOBS is the shape this measures -- fetch pages, narrow to a domain,
   pull one field out of each DOM. Not a traversal of one document: that was
   measured separately and DECODING wins it, because touching every node pays
   the decode anyway."
  [i bucket pad]
  {"url" (str "https://" bucket "/page/" i)
   "domain" bucket
   "fetched_at" (+ 1700000000000 i)
   "headers" {"content-type" "text/html" "server" "nginx"}
   "dom" (dom-node (max 1 (long (Math/round (Math/log (max 2.0 (double pad)))))) 3 i)
   ;; The interesting field, AFTER the DOM: an early field never pays for
   ;; document size, and quoting only that is the flattering half.
   "extracted" {"title" (str "Page " i " | " bucket)
                "canonical" (str "https://" bucket "/c/" i)}})

(def ^:private lmdb-path ["extracted" "canonical"])
(def ^:private pg-proj "doc->'extracted'->>'canonical'")
(def ^:private pg-narrow "doc->>'domain'")

;;; -------------------------------------------------------------------- arms

(def ^:private domains ["linkedin.com" "github.com" "wikipedia.org" "nytimes.com"])
(defn- domain-of [i buckets] (nth domains (mod (long i) (long buckets))))

(defn- build-lmdb! [dir rows buckets pad idx]
  (let [path (str dir "/klmdb-c-" (System/nanoTime))
        store (if (pos? (long idx))
                (s/connect-store path :navigable? true :index idx)
                (s/connect-store path :navigable? true))]
    (doseq [i (range rows)]
      ;; THE IMPORTANT FIELD IS IN THE KEY, so narrowing is a prefix scan over
      ;; the primary keyspace rather than a lookup into a second structure.
      (k/assoc store ["ev" (domain-of i buckets) i]
               (record i (domain-of i buckets) pad) {:sync? true}))
    [store path (alength ^bytes (s/get store ["ev" (domain-of 0 buckets) 0]))]))

(defn- build-pg! [ds rows buckets pad]
  (jdbc/execute! ds ["drop table if exists cj"])
  (jdbc/execute! ds ["create table cj (id int primary key, doc jsonb)"])
  (with-open [con (jdbc/get-connection ds)
              ps (jdbc/prepare con ["insert into cj (id, doc) values (?, ?::jsonb)"])]
    (doseq [batch (partition-all 500 (range rows))]
      (doseq [i batch]
        (prep/set-parameters
         ps [i (json/write-str (record i (domain-of i buckets) pad))])
        (.addBatch ps))
      (.executeBatch ps)))
  ;; THE INDEX POSTGRES DESERVES. Without it this is a strawman: an expression
  ;; index on the narrowing path is what a competent user writes, and it makes
  ;; the selection O(log n) exactly as the prefix scan is on our side.
  (jdbc/execute! ds [(str "create index cj_bucket on cj ((" pg-narrow "))")])
  (jdbc/execute! ds ["analyze cj"])
  (jdbc/execute! ds [(str "select count(" pg-proj ") from cj where " pg-narrow " = 'linkedin.com'")]))

(defn- lmdb-composite [store bucket]
  (reduce (fn [acc [_ v]] (if v (inc (long acc)) acc)) 0
          (s/project store {:prefix ["ev" bucket]} lmdb-path)))

(defn- pg-composite [ds bucket]
  (-> (jdbc/execute! ds [(str "select count(" pg-proj ") as c from cj where "
                              pg-narrow " = ?") bucket])
      first :c))

(defn- pg-server-ms
  "Postgres' own `Execution Time`, in ms, WITHOUT the JDBC round trip.

   THE ROUND TRIP IS NOT A PROPERTY OF JSONB. Measured here: a query Postgres
   executes in 0.34 ms took 18.5 ms of wall clock, so ~18 ms was protocol,
   planning and transport. Quoting the wall-clock ratio would be comparing our
   in-process fast path against their transport-inclusive slow one -- the same
   mistake this project already made once against hako, where a competitor's
   per-call constructor was benchmarked as though it were their hot path.

   Both numbers are reported: the round trip is a real cost of talking to a
   server, but it is not evidence about document navigation."
  [ds bucket]
  (let [rows (jdbc/execute! ds [(str "explain (analyze, buffers, format text) select count("
                                     pg-proj ") from cj where " pg-narrow " = '" bucket "'")])
        txt (str/join "\n" (map (comp str first vals) rows))]
    (if-let [m (re-find #"Execution Time: ([0-9.]+) ms" txt)]
      (Double/parseDouble (second m))
      Double/NaN)))

;;; ------------------------------------------------------------------- sweep

(defn -main [& args]
  (let [opts (apply hash-map (map read-string args))
        rows (long (get opts '--rows 10000))
        pad (long (get opts '--pad 400))
        dir (str (get opts '--dir (str (System/getProperty "user.home") "/klmdb-bench")))
        explain? (boolean (get opts '--explain false))
        idx (long (get opts '--index 0))
        ds (jdbc/get-datasource db)]
    (.mkdirs (File. dir))
    (println "rows:" rows " pad:" pad " index:" idx " dir:" dir " fs:" (fs-of dir))
    (println "power profile:" (power-profile))
    (println "postgres:" (:version (first (jdbc/execute! ds ["select version() as version"]))))
    (println)
    (println (format "%9s %8s %9s %11s %11s %11s %8s %11s"
                     "buckets" "matched" "blob B" "lmdb ms" "pg srv ms" "pg wall ms"
                     "ratio*" "lmdb MB"))
    (println "  ratio* uses Postgres SERVER time; wall clock includes the JDBC round trip")
    (doseq [buckets [1 2 4]]
      (let [[store path blob] (build-lmdb! dir rows buckets pad idx)]
        (try
          (build-pg! ds rows buckets pad)
          (let [bucket "linkedin.com"
                want (long (Math/ceil (/ (double rows) buckets)))]
            (assert (= want (lmdb-composite store bucket)) "lmdb arm disagrees")
            (assert (= want (pg-composite ds bucket)) "postgres arm disagrees")
            (when explain?
              (println "   plan:"
                       (->> (jdbc/execute!
                             ds [(str "explain (analyze, buffers) select count(" pg-proj
                                      ") from cj where " pg-narrow " = 'linkedin.com'")])
                            (map (comp str first vals)) (str/join " | "))))
            (let [l (bench-ms 3 #(lmdb-composite store bucket))
                  p (bench-ms 3 #(pg-composite ds bucket))
                  srv (nth (sort (repeatedly 3 #(pg-server-ms ds bucket))) 1)]
              (println (format "%9d %8d %9d %11.3f %11.3f %11.3f %8.2fx %11.2f"
                               buckets want blob l srv p (/ srv l)
                               (alloc-mb #(lmdb-composite store bucket))))))
          (finally
            (try (.close ^java.lang.AutoCloseable store) (catch Throwable _ nil))
            (let [d (File. ^String path)]
              (when (.exists d)
                (doseq [^File f (.listFiles d)] (.delete f))
                (.delete d)))))))
    (shutdown-agents)))
