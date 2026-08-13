(ns konserve-lmdb.yggdrasil-test
  "Runs yggdrasil's protocol COMPLIANCE suite against the konserve-lmdb ZFS
  clone=branch adapter, in the delegated sandbox. Environment-specific: SKIPS
  unless ZFS + the mount helper are present. Run with the :yggdrasil alias."
  (:require [clojure.test :refer [deftest is testing]]
            [clojure.java.shell :as shell]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [yggdrasil.compliance :as compliance]
            [yggdrasil.protocols :as p]
            [konserve-lmdb.fork :as fork]
            [konserve-lmdb.yggdrasil :as ya]))

(def ^:private helper
  (or (System/getenv "KLMDB_FORK_HELPER")
      (.getAbsolutePath (io/file "bench/klmdb-zfs-mount.sh"))))

(defn- available? []
  (and (.exists (io/file helper))
       (zero? (:exit (shell/sh "zfs" "list" "-H" "rpool/klmdb-lab")))
       (let [{:keys [err]} (shell/sh "sudo" "-n" helper)]
         (not (re-find #"(?i)password|a terminal is required" (str err))))))

(deftest ^:integration adapter-passes-yggdrasil-compliance
  (if-not (available?)
    (println "konserve-lmdb.yggdrasil-test: ZFS sandbox/helper absent -- SKIPPING")
    (let [backend (fork/zfs-backend {:pool "rpool" :prefix "klmdb-lab" :mount-base "/klmdb-lab"
                                     :mount {:helper helper}})
          run     (str "cmp" (subs (str (random-uuid)) 0 8))
          n       (atom 0)
          created (atom [])
          fixture {:create-system   (fn [] (let [nm (str run "n" (swap! n inc))]
                                             (swap! created conj nm)
                                             (ya/init! backend nm)))
                   :mutate          (fn [sys] (ya/write-entry sys (str "mut-" (subs (str (random-uuid)) 0 8)) true))
                   :commit          (fn [sys msg] (p/commit! sys msg))
                   :close!          (fn [sys] (ya/close! sys))
                   :write-entry     (fn [sys k v] (ya/write-entry sys k v))
                   :read-entry      (fn [sys k] (ya/read-entry sys k))
                   :count-entries   (fn [sys] (ya/count-entries sys))
                   :delete-entry    (fn [sys k] (ya/delete-entry sys k))
                   :supports-concurrent? false}]
      (testing "ZFS clone=branch adapter satisfies the advertised protocols"
        (try
          (compliance/run-compliance-tests fixture)
          (finally
            ;; tear down every system this run created (all branches, forks first)
            (doseq [nm @created]
              (try (ya/destroy! {:backend backend :system-name nm :stores (atom {})})
                   (catch Exception _)))))))))
