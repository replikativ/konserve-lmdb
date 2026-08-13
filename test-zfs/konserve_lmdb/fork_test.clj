(ns konserve-lmdb.fork-test
  "Integration test for physical store forks (`konserve-lmdb.fork`). ZFS and the
  prefix-guarded mount helper are environment-specific, so this test SKIPS itself
  unless the delegated sandbox and helper are present. Run with the :zfs alias."
  (:require [clojure.test :refer [deftest is testing]]
            [clojure.java.shell :as shell]
            [clojure.java.io :as io]
            [konserve-lmdb.fork :as fork]
            [konserve-lmdb.store :as s]
            [konserve.core :as k]))

(def ^:private helper
  (or (System/getenv "KLMDB_FORK_HELPER")
      (System/getProperty "klmdb.fork.helper")
      (.getAbsolutePath (io/file "bench/klmdb-zfs-mount.sh"))))

(def ^:private pool "rpool")
(def ^:private prefix "klmdb-lab")

(defn- available?
  "True only when the ZFS sandbox exists AND the mount helper is granted
  passwordless. A machine without the lab set up skips cleanly rather than fails."
  []
  (and (.exists (io/file helper))
       (zero? (:exit (shell/sh "zfs" "list" "-H" (str pool "/" prefix))))
       (let [{:keys [err]} (shell/sh "sudo" "-n" helper)]  ; no args -> usage exit; proves sudo -n works
         (not (re-find #"(?i)password|a terminal is required" (str err))))))

(deftest ^:integration physical-fork-copies-and-isolates
  (if-not (available?)
    (println "konserve-lmdb.fork-test: ZFS sandbox/helper absent -- SKIPPING")
    (testing "fork! duplicates a whole store O(1); the copies are independent"
      (let [backend (fork/zfs-backend {:pool pool :prefix prefix :mount-base "/klmdb-lab"
                                       :mount {:helper helper}})
            a "itforka", b "itforkb"]
        (doseq [n [b a]] (try (fork/destroy! backend n) (catch Exception _)))  ; clean slate
        (try
          (let [pa (fork/init-store! backend a)
                sa (s/connect-store pa)]
            (k/assoc sa :x 1 {:sync? true})
            (k/assoc sa :y 2 {:sync? true})
            (s/release-store sa)
            (let [pb (fork/fork! backend a b)
                  sb (s/connect-store pb)]
              (is (= 1 (k/get sb :x nil {:sync? true})) "fork sees the source's data")
              (is (= 2 (k/get sb :y nil {:sync? true})))
              (k/assoc sb :z 3 {:sync? true})               ; diverge the fork
              (s/release-store sb)
              (let [sa2 (s/connect-store pa)]
                (is (nil? (k/get sa2 :z nil {:sync? true}))
                    "source is isolated from the fork's later writes")
                (s/release-store sa2))
              (is (= ["fork-itforkb"] (fork/snapshots backend a))
                  "fork! left its snapshot on the source")))
          (finally
            (doseq [n [b a]] (try (fork/destroy! backend n) (catch Exception _)))))))))
