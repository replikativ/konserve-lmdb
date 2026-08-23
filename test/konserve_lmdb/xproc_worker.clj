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
   reports what happened. Both print one EDN map."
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
                       (catch Exception e {:outcome (or (:type (ex-data e)) :other)}))))))
    (flush)
    (System/exit 0)))
