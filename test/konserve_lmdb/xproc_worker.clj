(ns konserve-lmdb.xproc-worker
  "A worker for the cross-process tests, run in ITS OWN JVM.

   It has to be a separate process. LMDB forbids opening one environment twice
   within a process, and konserve's `go-locked` serialises everything sharing a
   store instance — so a single JVM cannot exercise the `:machine` claim at all."
  (:require [konserve-lmdb.store :as s]
            [konserve.core :as k]))

(defn -main
  "`move <path>` writes the key once, unconditionally, moving its revision.
   `fence <path> <revision>` attempts a fenced write with the revision given and
   reports what happened. `incr <path> <n> <parties>` increments `:c` n times,
   each a READ of value and revision followed by a SEPARATE fenced write,
   retrying on conflict -- so two of these racing lose increments unless the
   fence holds. It first waits until `parties` workers have checked in under
   `:ready`, so JVM start-up times do not keep them from overlapping.
   All print one EDN map."
  [op path & args]
  (let [store (s/connect-store path)]
    (println
     (pr-str
      (case op
        "move" (do (k/assoc-in store [:k] :moved-by-other-process {:sync? true})
                   {:moved true :revision (k/revision store :k {:sync? true})})
        "fence" (let [rev (read-string (first args))]
                  (try (k/assoc-in store [:k] :written-by-fencer
                                   {:sync? true :expected-revision rev})
                       {:outcome :accepted}
                       (catch Exception e {:outcome (or (:type (ex-data e)) :other)})))
        "incr" (let [n (Long/parseLong (first args))
                     parties (Long/parseLong (second args))
                     conflicts (atom 0)]
                 (k/update-in store [:ready] (fnil inc 0) {:sync? true})
                 (while (< (k/get store :ready 0 {:sync? true}) parties)
                   (Thread/onSpinWait))
                 (dotimes [_ n]
                   (loop []
                     (let [[v r] (k/get store :c nil {:sync? true :with-revision? true})
                           ok? (try (k/assoc store :c (inc v) {:sync? true :expected-revision r})
                                    true
                                    (catch Exception e
                                      (if (= :konserve/revision-mismatch (:type (ex-data e)))
                                        false
                                        (throw e))))]
                       (when-not ok?
                         (swap! conflicts inc)
                         (recur)))))
                 {:done n :conflicts @conflicts}))))
    (flush)
    (System/exit 0)))
