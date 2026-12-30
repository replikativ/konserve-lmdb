(ns konserve-lmdb.lifetime-test
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is]]
            [konserve-lmdb.native :as n]
            [konserve-lmdb.lock-file :as locks])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(defn- trial [f]
  (let [dir (.toFile (Files/createTempDirectory "lmdb-open" (make-array FileAttribute 0)))]
    (try (f (.getPath dir))
         (finally (doseq [file (reverse (file-seq dir))] (io/delete-file file))))))

(defn- failure [f]
  (try (f) nil (catch clojure.lang.ExceptionInfo e (:type (ex-data e)))))

(deftest reservation-and-ownership
  (trial
   (fn [path]
     (with-redefs [locks/reserve! (fn [& _] (throw (ex-info "full" {:type ::full})))]
       (is (= ::full (failure #(n/open-env path))))
       (is (not (.exists (io/file path "data.mdb")))))
     (let [env (n/open-env path)]
       (try
         (is (= :konserve-lmdb/already-open
                (failure #(n/open-env (str path "/.") :flags n/MDB_RDONLY))))
         (finally (n/close-env env))))
     (with-redefs [locks/reserve! (fn [& _] (throw (ex-info "unexpected" {})))]
       (n/close-env (n/open-env path :flags (bit-or n/MDB_NOLOCK n/MDB_RDONLY)))))))

(deftest manual-transaction-drains-before-close
  (doseq [[begin finish] [[n/begin-read-txn n/end-read-txn]
                          [n/begin-write-txn n/abort-write-txn]
                          [n/begin-write-txn n/commit-write-txn]]]
    (trial
     (fn [path]
       (let [env (n/open-env path)
             txn (begin env)
             ;; Never race native close against an unpinned handle if this regresses.
             _ (assert (= 1 (.get ^java.util.concurrent.atomic.AtomicLong (:in-flight env))))
             closing (future (n/close-env env) :done)]
         (try
           (loop [left 500]
             (when (and (pos? left) (not (n/env-closed? env)))
               (Thread/sleep 5)
               (recur (dec left))))
           (is (n/env-closed? env))
           (is (not (realized? closing)))
           (is (= :konserve-lmdb/env-closed (failure #(begin env))))
           (finally (finish txn)))
         (is (= :done (deref closing 5000 :timeout))))))))

(deftest failed-begin-releases-claim
  (trial
   (fn [path]
     (n/close-env (n/open-env path))
     (let [env (n/open-env path :flags n/MDB_RDONLY)]
       (try
         (is (thrown? clojure.lang.ExceptionInfo (n/begin-write-txn env)))
         (is (zero? (.get ^java.util.concurrent.atomic.AtomicLong (:in-flight env))))
         (finally (n/close-env env)))))))

(deftest failed-batches-do-not-return-or-commit-partial-results
  (trial
   (fn [path]
     (let [env (n/open-env path)
           k (byte-array [1])]
       (try
         (n/lmdb-put env k (byte-array [42]))
         (is (= [k] (keys (n/lmdb-multi-get env [k (byte-array [2])]))))
         (is (thrown? clojure.lang.ExceptionInfo (n/lmdb-multi-get env [k (byte-array 0)])))
         (let [delete n/mdb-del
               calls (atom 0)]
           (with-redefs [n/mdb-del (fn [& args]
                                     (if (= 2 (swap! calls inc)) 5 (apply delete args)))]
             (is (thrown? clojure.lang.ExceptionInfo (n/lmdb-multi-del env [k (byte-array [2])])))))
         (is (= [42] (vec (n/lmdb-get env k))))
         (let [move n/mdb-cursor-get]
           (with-redefs [n/mdb-cursor-get (fn [cur key-val data-val op]
                                            (if (= op n/MDB_NEXT) 5 (move cur key-val data-val op)))]
             (is (thrown? clojure.lang.ExceptionInfo (n/lmdb-keys env)))))
         (is (= [[1]] (mapv vec (n/lmdb-keys env))))
         (finally (n/close-env env)))))))

(deftest only-owner-can-use-and-finish-a-transaction
  (trial
   (fn [path]
     (let [env (n/open-env path)
           k (byte-array [1])]
       (try
         (n/lmdb-put env k (byte-array [42]))
         (doseq [[begin finish] [[n/begin-read-txn n/end-read-txn]
                                 [n/begin-write-txn n/abort-write-txn]
                                 [n/begin-write-txn n/commit-write-txn]]]
           (let [txn (begin env)
                 seg (when (:arena txn) (second (n/get-segment txn k)))]
             (try
               (is (= :konserve-lmdb/wrong-thread @(future (failure #(n/get-in-txn txn k)))))
               (is (= :konserve-lmdb/wrong-thread @(future (failure #(finish txn)))))
               (is (= [42] (vec (n/get-in-txn txn k))))
               (finally (finish txn)))
             (when seg (is (not (.isAlive (.scope ^java.lang.foreign.MemorySegment seg)))))
             (is (= :konserve-lmdb/txn-closed (failure #(finish txn))))
             (is (= :konserve-lmdb/txn-closed (failure #(n/get-in-txn txn k))))))
         (finally (n/close-env env)))))))

(deftest bursts-reuse-the-entire-native-pool
  (trial
   (fn [path]
     (let [env (n/open-env path)]
       (try
         ;; Simulate 96 outstanding borrowers without spawning 96 threads.
         (doseq [[borrow give-back] [[#'n/get-pooled-mdb-val #'n/return-pooled-mdb-val]
                                     [#'n/get-pooled-ptr #'n/return-pooled-ptr]]]
           (let [burst (fn []
                         (let [xs (repeatedly 96 #(borrow env))
                               held (vec xs)]
                           (doseq [x held] (give-back env x))
                           (set held)))
                 first-burst (burst)]
             (is (= 96 (count first-burst)))
             (is (= first-burst (burst)))))
         (finally (n/close-env env)))))))
