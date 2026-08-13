(ns konserve-lmdb.projection-profile
  "Systematic profile of projection against decoding, across blob size.

   Run it yourself:

     clojure -M:bench-projection                ; default sweep
     clojure -M:bench-projection --scale 50     ; 50x the blob counts

   WHAT THIS MEASURES, and why it is shaped this way:

   `project` reads one field out of every blob in a key range through
   `boring.nav`, never materialising the documents. `scan` decodes each blob and
   then `get-in`s the same field. Both walk the same keys in the same order over
   the same store, so the only difference is materialisation.

   The baseline is deliberately what a competent user would otherwise write --
   `scan` plus `get-in` -- not a strawman.

   EVERY SIZE IS CHECKED FOR CORRECTNESS before it is timed. A projection that
   is fast and wrong is worthless, and the failure mode of a mis-navigated blob
   is a wrong answer rather than an exception.

   THE LOSING CASES ARE IN THE OUTPUT. Around 230 bytes projection is slower
   than decoding: the per-blob cost dominates and there is nothing worth
   skipping. A profile that only showed the flattering sizes would be
   marketing, so the sweep starts below the crossover on purpose.

   Machine state matters more than usual here. Set the governor to performance
   and run on an idle box, or the absolute numbers are noise -- the ratios
   survive load much better than the milliseconds do."
  (:require [konserve.core :as k]
            [konserve-lmdb.store :as s])
  (:import [java.io File]))

(set! *warn-on-reflection* true)

;;; Harness

(defn- tmp-path []
  (str "/tmp/klmdb-profile-" (System/nanoTime)))

(defn- delete-dir [^String p]
  (let [d (File. p)]
    (when (.exists d)
      (doseq [^File f (.listFiles d)] (.delete f))
      (.delete d))))

(defn- bench-ms
  "Mean wall-clock ms per invocation, after warmup and a collection."
  [reps f]
  (dotimes [_ (max 2 (quot (long reps) 4))] (f))
  (System/gc)
  (Thread/sleep 80)
  (let [t (System/nanoTime)]
    (dotimes [_ reps] (f))
    (/ (- (System/nanoTime) t) 1e6 (double reps))))

(defn- alloc-mb
  "Megabytes allocated by `f`, from this thread's allocation counter.

   Time alone would not settle the claim: the whole argument for projection is
   that it does not build the documents, and an allocation figure is what shows
   that directly. It is also the number a sustained workload feels, which
   criterium-style timing amortises away."
  [f]
  (let [bean (java.lang.management.ManagementFactory/getThreadMXBean)
        tid (.getId (Thread/currentThread))
        before (.getThreadAllocatedBytes
                ^com.sun.management.ThreadMXBean bean tid)]
    (f)
    (/ (- (.getThreadAllocatedBytes ^com.sun.management.ThreadMXBean bean tid)
          before)
       1048576.0)))

;;; Data

(def ^:private cities ["Berlin" "Hamburg" "Munich" "Cologne" "Leipzig"])

(defn- record
  "A document with fields at two depths and `pad` filler events.

   Shallow `[:id]` and deep `[:profile :address :city]` are measured separately
   because depth changes how much a navigation skips and how much a decode must
   build."
  [i pad]
  {:id i
   :name (str "user-" i)
   :profile {:address {:city (nth cities (mod (long i) 5))
                       :zip (str 10000 (mod (long i) 999))}
             :prefs {:theme :dark :lang "en"}}
   :score (double (mod (* (long i) 7) 100))
   :events (vec (repeatedly pad #(hash-map :t (rand-int 1000000)
                                           :path (str "/p/" (rand-int 10000))
                                           :kind "click")))})

(defn- build!
  "Fill a fresh store and return [store blob-bytes]."
  [path opts n pad]
  (let [store (apply s/connect-store path (mapcat identity opts))]
    (doseq [i (range n)]
      (k/assoc store ["u" i] (record i pad) {:sync? true}))
    [store (alength ^bytes (s/get store ["u" 0]))]))

;;; The profile

(defn- check!
  "Projection must agree with decode-then-get-in, at this size, on this data."
  [store path-in]
  (let [projected (into {} (s/project store {:prefix ["u"]} path-in))
        decoded (into {} (map (fn [[kk v]] [kk (get-in v path-in)]))
                      (s/scan store {:prefix ["u"]}))]
    (when-not (= projected decoded)
      (throw (ex-info "projection disagreed with decode"
                      {:n (count projected)
                       :first-diff (first (remove (fn [[kk v]] (= v (decoded kk)))
                                                  projected))})))
    (count projected)))

(defn- row [{:keys [pad blobs indexed?]}]
  (let [path (tmp-path)
        opts (if indexed? {:index 16} {:navigable? true})]
    (try
      (let [[store blob-b] (build! path opts blobs pad)]
        (try
          (check! store [:profile :address :city])
          (check! store [:id])
          (let [reps (max 3 (min 25 (quot 30000 (long blobs))))
                deep-p (bench-ms reps #(count (into [] (s/project store {:prefix ["u"]}
                                                                  [:profile :address :city]))))
                deep-s (bench-ms reps #(count (into [] (map (fn [[_ v]] (get-in v [:profile :address :city])))
                                                    (s/scan store {:prefix ["u"]}))))
                shal-p (bench-ms reps #(count (into [] (s/project store {:prefix ["u"]} [:id]))))
                shal-s (bench-ms reps #(count (into [] (map (comp :id second))
                                                    (s/scan store {:prefix ["u"]}))))
                ap (alloc-mb #(count (into [] (s/project store {:prefix ["u"]}
                                                         [:profile :address :city]))))
                as (alloc-mb #(count (into [] (map (fn [[_ v]] (get-in v [:profile :address :city])))
                                           (s/scan store {:prefix ["u"]}))))]
            {:blob-b blob-b :blobs blobs :indexed? indexed?
             :deep-p deep-p :deep-s deep-s :shal-p shal-p :shal-s shal-s
             :alloc-p ap :alloc-s as})
          (finally (s/release-store store))))
      (finally (delete-dir path)))))

(def ^:private default-sweep
  [{:pad 0    :blobs 4000 :indexed? false}
   {:pad 2    :blobs 4000 :indexed? false}
   {:pad 12   :blobs 2000 :indexed? false}
   {:pad 60   :blobs 1000 :indexed? false}
   {:pad 300  :blobs  400 :indexed? false}
   {:pad 300  :blobs  400 :indexed? true}
   {:pad 1500 :blobs  100 :indexed? false}
   {:pad 1500 :blobs  100 :indexed? true}])

(defn- fmt-row [{:keys [blob-b blobs indexed? deep-p deep-s shal-p shal-s alloc-p alloc-s]}]
  (format "%8d %7d %5s | %8.2f %8.2f %7.2fx | %8.2f %8.2f %7.2fx | %8.1f %8.1f %6.1fx"
          blob-b blobs (if indexed? "idx" "-")
          deep-p deep-s (/ deep-s deep-p)
          shal-p shal-s (/ shal-s shal-p)
          alloc-p alloc-s (/ alloc-s (max 0.001 alloc-p))))

(defn run
  ([] (run default-sweep))
  ([sweep]
   (println)
   (println "konserve-lmdb projection profile")
   (println (str "  jvm " (System/getProperty "java.version")
                 "  cpus " (.availableProcessors (Runtime/getRuntime))))
   (println (str "  load " (try (.trim ^String (slurp "/proc/loadavg"))
                                (catch Throwable _ "unavailable"))
                 "   governor " (try (.trim ^String (slurp "/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor"))
                                     (catch Throwable _ "unavailable"))))
   (println "  project = boring.nav, no materialisation | scan+get = decode then get-in")
   (println)
   (println (format "%8s %7s %5s | %8s %8s %8s | %8s %8s %8s | %8s %8s %7s"
                    "blob B" "blobs" "idx?"
                    "deep prj" "deep scn" "speedup"
                    "shal prj" "shal scn" "speedup"
                    "alloc P" "alloc S" "less"))
   (let [rows (mapv (fn [spec] (let [r (row spec)] (println (fmt-row r)) r)) sweep)]
     (println)
     (println "ms per full pass; alloc in MB per pass. Correctness asserted at every size.")
     (let [losing (filter #(< (/ (:deep-s %) (:deep-p %)) 1.0) rows)]
       (if (seq losing)
         (println (format "Projection LOSES below ~%d B: fixed per-blob cost dominates and
there is nothing worth skipping." (apply max (map :blob-b losing))))
         (println "Projection won at every size measured.")))
     rows)))

(defn -main
  "`--scale N` multiplies every blob count in the sweep, so the shape of the
   sweep is preserved and only its size changes. `--scale 100` on the default
   turns the 4000-blob rows into 400 000."
  [& args]
  (let [m (apply hash-map args)
        scale (or (some-> (get m "--scale") Double/parseDouble) 1.0)]
    (run (mapv #(update % :blobs (fn [b] (max 20 (long (* scale (long b))))))
               default-sweep)))
  (shutdown-agents))
