(ns konserve-lmdb.sweep-test
  "In-memory protocol dispatch checks. No mounts, pools or LMDB data."
  (:require [clojure.test :refer [deftest is testing]]
            [konserve-lmdb.fork :as fork]
            [konserve-lmdb.yggdrasil :as z]
            [yggdrasil.protocols :as p]))

(deftest sweep-contract
  (let [s (z/create nil "test")
        destroyed (atom [])
        guard (ns-resolve 'yggdrasil.protocols 'require-retaining-sweep!)
        legacy? (= "legacy" (System/getProperty "sweep.contract"))]
    (with-redefs [fork/stores (constantly ["test-main"])
                  fork/snapshots (fn [_ _] ["live" "stale"])
                  fork/destroy-snapshot! (fn [_ dataset tag]
                                           (swap! destroyed conj [dataset tag]))]
      (is (= legacy? (:garbage-collectable (p/capabilities s))))
      (is (= legacy? (satisfies? p/GarbageCollectable s)))
      (if legacy?
        (testing "old coordinators supply explicit deletion candidates"
          (p/gc-sweep! s #{"stale"} {:dry-run? true})
          (is (empty? @destroyed))
          (is (= 1 (:reclaimed (p/gc-sweep! s #{"stale"}))))
          (is (= [["test-main" "stale"]] @destroyed))
          (with-redefs [fork/destroy-snapshot!
                        (fn [& _] (throw (ex-info "Clone origin" {})))]
            (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Clone origin"
                                  (p/gc-sweep! s #{"stale"})))))
        (testing "a retained ID never reaches physical deletion"
          (when guard
            (is (= ::p/unknown-sweep-contract
                   (try (guard s) :accepted
                        (catch clojure.lang.ExceptionInfo e (:type (ex-data e)))))))
          (is (thrown? IllegalArgumentException (p/gc-sweep! s #{"live"})))
          (is (thrown? IllegalArgumentException
                       (p/gc-sweep! s #{"live"} {:candidate-ids #{"stale"}})))
          (is (empty? @destroyed)))))))
