(ns konserve-lmdb.xproc-worker
  "A worker for the cross-process tests, run in ITS OWN JVM.

   It has to be a separate process. LMDB forbids opening one environment twice
   within a process, so a single JVM cannot exercise the `:machine` claim at all."
  (:require [konserve-lmdb.store :as s]
            [konserve.core :as k])
  (:import [java.io File]
           [java.lang ProcessHandle]))

(def ^:private barrier-timeout-ms 120000)

(defn- barrier!
  "Wait until `parties` workers have arrived at `tag` in directory `dir`, each
   marking its arrival with a file.

   A worker that gives up -- after `barrier-timeout-ms` -- leaves an `abort` file,
   and every barrier in that directory then fails at once: one slow or dead
   partner fails the run for both, instead of the other running on alone until
   its own timeout at the next barrier."
  [^String dir ^String tag parties]
  (let [d (File. dir)
        prefix (str tag "-")
        abort (File. d "abort")
        deadline (+ (System/currentTimeMillis) barrier-timeout-ms)]
    (.createNewFile (File. d (str prefix (.pid (ProcessHandle/current)))))
    (loop []
      (when (< (count (filter #(.startsWith ^String % prefix) (.list d))) parties)
        (when (.exists abort)
          (throw (ex-info "partner aborted" {:type :partner-aborted :tag tag})))
        (when (> (System/currentTimeMillis) deadline)
          (.createNewFile abort)
          (throw (ex-info "barrier timed out" {:type :barrier-timeout :tag tag})))
        (Thread/onSpinWait)
        (recur)))))

(defn- outcome [f]
  (try (f) :accepted
       (catch Exception e (or (:type (ex-data e)) :other))))

(defn- run [op path args]
  (case op
    "move" (let [store (s/connect-store path)]
             (k/assoc-in store [:k] :moved-by-other-process {:sync? true})
             {:moved true :revision (k/revision store :k {:sync? true})})
    "fence" (let [store (s/connect-store path)
                  rev (read-string (first args))]
              {:outcome (outcome #(k/assoc-in store [:k] :written-by-fencer
                                              {:sync? true :expected-revision rev}))})
    ;; `incr <path> <n> <parties> <barrier-dir>`: n increments of `:c`, each a
    ;; READ of value and revision followed by a SEPARATE fenced write, retrying
    ;; on conflict -- so racing workers lose increments unless the fence holds.
    ;; They start together, so JVM start-up times cannot keep them apart.
    "incr" (let [[n parties bdir] args
                 n (Long/parseLong n)
                 store (s/connect-store path)
                 conflicts (atom 0)]
             (barrier! bdir "incr" (Long/parseLong parties))
             (dotimes [i n]
               (loop [first? (if (zero? i) true false)]
                 (let [[v r] (k/get store :c nil {:sync? true :with-revision? true})
                       ;; Every worker holds the same first revision before any
                       ;; writes, so at least one first write must conflict.
                       _ (when first? (barrier! bdir "first-read" (Long/parseLong parties)))
                       o (outcome #(k/assoc store :c (inc v) {:sync? true :expected-revision r}))]
                   (case o
                     :accepted nil
                     :konserve/revision-mismatch (do (swap! conflicts inc) (recur false))
                     (throw (ex-info "unexpected outcome" {:outcome o}))))))
             {:done n :conflicts @conflicts})
    ;; `v1-a <path> <barrier-dir>` / `v1-b ...`: the emptied-legacy-store
    ;; sequence. A opens an unmarked (v1) environment and deletes its last key;
    ;; then B opens the now-empty environment, which initialises it as v2, and
    ;; create-onlys `:head`; then A tries the same.
    "v1-a" (let [[bdir] args
                 store (s/connect-store path)]
             (k/dissoc store :old {:sync? true})
             (barrier! bdir "emptied" 2)
             (barrier! bdir "b-wrote" 2)
             {:key-format (:key-format store)
              :domain (k/conditional-write-domain store)
              :outcome (outcome #(k/assoc store :head :a {:sync? true :expected-revision k/absent}))})
    "v1-b" (let [[bdir] args]
             (barrier! bdir "emptied" 2)
             (let [store (s/connect-store path)
                   o (outcome #(k/assoc store :head :b {:sync? true :expected-revision k/absent}))]
               (barrier! bdir "b-wrote" 2)
               {:key-format (:key-format store)
                :domain (k/conditional-write-domain store)
                :outcome o}))
;; `hold-lock <path> <barrier-dir>`: hold a SHARED fcntl lock on byte 0 of
    ;; the environment's lock file -- what an LMDB opener that lost the race for
    ;; the exclusive lock holds -- until the parent creates `release`.
    "hold-lock" (let [[bdir] args
                      raf (java.io.RandomAccessFile. (File. ^String path "lock.mdb") "rw")
                      lock (.lock (.getChannel raf) 0 1 true)
                      release (File. ^String bdir "release")
                      deadline (+ (System/currentTimeMillis) barrier-timeout-ms)]
                  (.createNewFile (File. ^String bdir "locked"))
                  (while (and (not (.exists release)) (< (System/currentTimeMillis) deadline))
                    (Thread/sleep 5))
                  (.release lock)
                  (.close raf)
                  {:released true})
    ;; `first-open <base> <rounds> <parties> <barrier-dir> <id>`: for each round,
    ;; meet the other workers, then be among the FIRST to open a fresh directory
    ;; and create-only `:head` in it. The parent never opens these before.
    "first-open" (let [[rounds parties bdir id] args]
                   (vec
                    (for [r (range (Long/parseLong rounds))]
                      (do
                        (barrier! bdir (str "round" r) (Long/parseLong parties))
                        ;; An error in one round is that round's result, so both
                        ;; workers still meet at the next barrier.
                        (try
                          (let [store (s/connect-store (str path "/" r))]
                            (try
                              {:outcome (outcome #(k/assoc store :head id
                                                           {:sync? true :expected-revision k/absent}))
                               :key-format (:key-format store)}
                              (finally (s/release-store store))))
                          (catch Exception e
                            {:error (or (:type (ex-data e)) (str e))}))))))))

(defn -main
  "Print one EDN value: the result of `op`. See `run` for the operations."
  [op path & args]
  (println (pr-str (try (run op path args)
                        (catch Exception e {:error (or (:type (ex-data e)) (str e))}))))
  (flush)
  (System/exit 0))
