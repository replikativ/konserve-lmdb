(ns konserve-lmdb.gc-test
  "Key pages and batch deletion -- what `konserve.gc/sweep!` uses instead of
   listing every key and deleting through `multi-dissoc`."
  (:require [clojure.core.async :as async]
            [clojure.test :refer [deftest is testing]]
            [konserve.core :as k]
            [konserve.gc :as gc]
            [konserve.protocols :as p]
            [konserve-lmdb.buffer :as buf]
            [konserve-lmdb.keys :as kk]
            [konserve-lmdb.native :as n]
            [konserve-lmdb.store :as s])
  (:import [java.io File]
           [java.time Instant]
           [java.util Arrays Date UUID]))

(defn- tmp-path [] (str "/tmp/klmdb-gc-" (UUID/randomUUID)))

(defn- delete-dir [^File dir]
  (when (.exists dir)
    (doseq [^File f (.listFiles dir)] (.delete f))
    (.delete dir)))

(defmacro with-store [[sym & opts] & body]
  `(let [path# (tmp-path)
         ~sym (s/connect-store path# ~@opts)]
     (try ~@body
          (finally (s/release-store ~sym) (delete-dir (File. ^String path#))))))

(defn- all-pages
  "Every page of a scan with page size `limit`, in order."
  [store limit sync?]
  (loop [cursor nil pages []]
    (let [page (if sync?
                 (k/key-page store cursor {:sync? true :limit limit})
                 (async/<!! (k/key-page store cursor {:limit limit})))
          _ (when (instance? Throwable page) (throw page))
          pages (conj pages page)]
      (when (> (count pages) 10000) (throw (ex-info "scan did not end" {})))
      (if-let [c (:cursor page)] (recur c pages) pages))))

(defn- listed-keys [pages] (mapcat #(map :key (:keys %)) pages))

(defn- by-key [metas] (into {} (map (juxt :key identity)) metas))

(deftest stores-advertise-both-capabilities
  (with-store [store]
    (is (k/paged-keys? store))
    (is (k/batch-delete-capable? store)))
  (with-store [store :versioned? true]
    (is (k/paged-keys? store))
    (is (k/batch-delete-capable? store))))

;;; Key pages

(deftest an-empty-store-is-one-terminal-page
  (doseq [opts [[] [:versioned? true]]
          sync? [true false]]
    (let [path (tmp-path)
          store (apply s/connect-store path opts)]
      (try
        (is (= [{:keys [] :cursor nil}] (all-pages store 5 sync?))
            (str "opts " opts " sync? " sync?))
        (finally (s/release-store store) (delete-dir (File. ^String path)))))))

(deftest pages-list-exactly-what-keys-lists
  (doseq [versioned? [false true]
          sync? [true false]
          limit [1 3 7 25 26 1000]]
    (with-store [store :versioned? versioned?]
      (doseq [i (range 25)] (k/assoc store [:doc i] {:n i} {:sync? true}))
      ;; a second version of some, and two deletions -- in a versioned store
      ;; those are extra rows and tombstones the page has to see past
      (doseq [i (range 0 25 4)] (k/assoc store [:doc i] {:n (- i)} {:sync? true}))
      (k/dissoc store [:doc 3] {:sync? true})
      (k/dissoc store [:doc 12] {:sync? true})
      (let [pages (all-pages store limit sync?)
            listed (listed-keys pages)
            expected (k/keys store {:sync? true})
            ctx (str "versioned? " versioned? " sync? " sync? " limit " limit)]
        (is (every? #(<= (count (:keys %)) limit) pages) ctx)
        (is (= (count listed) (count (set listed))) (str "no key twice -- " ctx))
        (is (= (by-key expected) (by-key (mapcat :keys pages)))
            (str "same keys and the same metadata as k/keys -- " ctx))
        (is (= 23 (count listed)) ctx)
        (is (not-any? #{[:doc 3] [:doc 12]} listed) ctx)
        (is (= (sort-by second listed) listed) (str "in key order -- " ctx))
        (when (<= limit 23)
          (is (< 1 (count pages)) (str "several pages -- " ctx)))))))

(deftest a-full-last-page-is-followed-by-an-empty-terminal-one
  (with-store [store]
    (doseq [i (range 6)] (k/assoc store i i {:sync? true}))
    (let [pages (all-pages store 3 true)]
      (is (= [3 3 0] (map (comp count :keys) pages)))
      (is (nil? (:cursor (peek pages))))
      (is (every? string? (keep :cursor pages))))))

(deftest a-versioned-page-ends-on-a-group-boundary
  (testing "many versions per key, at a page size whose read chunks split
            groups, still list each live key once"
    (with-store [store :versioned? true]
      (doseq [v (range 6) i (range 10)]
        (k/assoc store i {:v v} {:sync? true}))
      (k/dissoc store 9 {:sync? true})
      (let [pages (all-pages store 2 true)]
        (is (= (range 9) (listed-keys pages)))
        (is (every? #(<= (count (:keys %)) 2) pages)))))
  (testing "a version written between two pages does not list its key again"
    (with-store [store :versioned? true]
      (doseq [i (range 6)] (k/assoc store i {:v 0} {:sync? true}))
      (let [p1 (k/key-page store nil {:sync? true :limit 3})
            _ (k/assoc store 2 {:v 1} {:sync? true})
            p2 (k/key-page store (:cursor p1) {:sync? true :limit 3})]
        (is (= [0 1 2] (map :key (:keys p1))))
        (is (= [3 4 5] (map :key (:keys p2))))
        (is (nil? (:cursor p2))
            "a versioned page knows it is the last: it looked one group ahead")))))

(deftest a-key-written-between-pages-is-listed-once-or-not-at-all
  (with-store [store]
    (doseq [i [0 2 4 6]] (k/assoc store i i {:sync? true}))
    (let [p1 (k/key-page store nil {:sync? true :limit 2})
          _ (k/assoc store 1 1 {:sync? true})   ; behind the cursor: not seen
          _ (k/assoc store 5 5 {:sync? true})   ; ahead of it: seen
          rest-pages (loop [c (:cursor p1) acc []]
                       (if c
                         (let [p (k/key-page store c {:sync? true :limit 2})]
                           (recur (:cursor p) (conj acc p)))
                         acc))]
      (is (= [0 2 4 5 6] (concat (map :key (:keys p1)) (listed-keys rest-pages)))))))

(deftest a-foreign-cursor-is-refused
  (with-store [store]
    (k/assoc store :a 1 {:sync? true})
    (doseq [bad [42 "not base64!" (byte-array 3)]]
      (is (= :konserve-lmdb/invalid-key-page-cursor
             (:type (ex-data (try (k/key-page store bad {:sync? true :limit 2})
                                  (catch clojure.lang.ExceptionInfo e e)))))
          (pr-str bad)))))

;; Over the 512-row read chunk, so the group spans chunks at every page size.
(deftest a-long-history-is-one-key-at-any-page-size
  (with-store [store :versioned? true]
    (doseq [i (range 10)] (k/assoc store i {:v 0} {:sync? true}))
    (doseq [v (range 600)] (k/assoc store 5 {:v v} {:sync? true}))
    (k/dissoc store 7 {:sync? true})
    (doseq [limit [1 2 3 1000]]
      (let [pages (all-pages store limit true)]
        (is (= [0 1 2 3 4 5 6 8 9] (listed-keys pages)) (str "limit " limit))
        (is (= {:v 599} (k/get store 5 nil {:sync? true})))
        (is (= (by-key (k/keys store {:sync? true})) (by-key (mapcat :keys pages)))
            (str "the newest version's metadata -- limit " limit))))))

(deftest append-log-entries-are-not-listed
  (testing "they take page slots, so a page can come back empty and still
            not be the last"
    (with-store [store]
      (k/assoc store :a 1 {:sync? true})
      (doseq [i (range 5)] (k/append store :log i {:sync? true}))
      (k/assoc store :z 1 {:sync? true})
      (let [expected (set (map :key (k/keys store {:sync? true})))]
        (is (= #{:a :log :z} expected))
        (doseq [limit [1 2 4]]
          (let [pages (all-pages store limit true)]
            (is (= expected (set (listed-keys pages))) (str "limit " limit))
            (is (= 3 (count (listed-keys pages))) (str "limit " limit))))))))

(deftest a-v1-store-pages-and-deletes
  (let [path (tmp-path)]
    (.mkdirs (File. ^String path))
    (let [env (n/open-env path {})]
      (try
        (doseq [i (range 17)]
          (n/lmdb-put env (buf/encode [:u i])
                      (buf/encode {:meta {:key [:u i] :type :edn :last-write (Date.)}
                                   :value {:n i}})))
        (finally (n/close-env env))))
    (let [store (s/connect-store path :format :v1)]
      (try
        (is (= :v1 (:key-format store)))
        (let [pages (all-pages store 4 true)]
          (is (= (set (map #(vector :u %) (range 17))) (set (listed-keys pages))))
          (is (= 17 (count (listed-keys pages))))
          (is (= (by-key (k/keys store {:sync? true})) (by-key (mapcat :keys pages)))))
        (is (= #{[:u 3] [:u 4] [:missing]}
               (k/batch-dissoc store [[:u 3] [:u 4] [:missing]] {:sync? true})))
        (is (= 15 (count (k/keys store {:sync? true}))))
        (is (nil? (k/get store [:u 3] nil {:sync? true})))
        (finally (s/release-store store) (delete-dir (File. ^String path)))))))

;;; Batch deletion

(deftest batch-delete-removes-present-and-counts-missing
  (doseq [versioned? [false true]
          sync? [true false]]
    (with-store [store :versioned? versioned?]
      ;; more than one write transaction's worth
      (let [present (mapv #(vector :p %) (range 2500))
            missing (mapv #(vector :m %) (range 30))
            keep-key [:keep 1]
            ctx (str "versioned? " versioned? " sync? " sync?)]
        (k/multi-assoc store (into {keep-key :x} (map (fn [kk] [kk 1])) present) {:sync? true})
        (let [requested (into present missing)
              deleted (if sync?
                        (k/batch-dissoc store requested {:sync? true})
                        (async/<!! (k/batch-dissoc store requested)))]
          (is (= (set requested) deleted) ctx)
          (is (= [keep-key] (map :key (k/keys store {:sync? true}))) ctx)
          (is (not (k/exists? store [:p 7] {:sync? true})) ctx)
          (is (= :x (k/get store keep-key nil {:sync? true})) ctx))))))

(deftest a-versioned-batch-delete-is-a-tombstone
  (with-store [store :versioned? true]
    (k/assoc store :a 1 {:sync? true})
    (let [before (s/current-sequence store)]
      (is (= #{:a :never} (k/batch-dissoc store [:a :never] {:sync? true})))
      (is (nil? (k/get store :a nil {:sync? true})))
      (testing "a read as of a point before the delete still sees the value"
        (is (= 1 (s/as-of store :a before))))
      (is (= ::s/deleted (second (first (s/history store :a)))))
      (testing "an absent key gets no tombstone -- it already reads as absent"
        (is (= [] (s/history store :never)))))))

(deftest a-failed-key-is-reported-and-the-rest-deleted
  (testing "a key this store cannot encode fails alone"
    (with-store [store]
      (k/assoc store :a 1 {:sync? true})
      (k/assoc store :b 2 {:sync? true})
      (let [bad {:not "orderable"}
            res (p/-batch-delete store [:a bad :b :missing] {:sync? true})]
        (is (= #{:a :b :missing} (:deleted res)))
        (is (= #{bad} (set (keys (:failed res)))))
        (is (= [] (k/keys store {:sync? true})))
        (testing "and batch-dissoc throws with both categories"
          (k/assoc store :c 3 {:sync? true})
          (let [ex (try (k/batch-dissoc store [:c bad] {:sync? true}) nil
                        (catch clojure.lang.ExceptionInfo e e))]
            (is (= :konserve/batch-delete-incomplete (:type (ex-data ex))))
            (is (= #{:c} (:deleted (ex-data ex))))
            (is (contains? (:failed (ex-data ex)) bad)))))))
  (testing "a write transaction that cannot run fails its keys, not silently"
    (let [path (tmp-path)
          store (s/connect-store path)]
      (try
        (k/assoc store :a 1 {:sync? true})
        (s/release-store store)
        (let [res (p/-batch-delete store [:a :b] {:sync? true})]
          (is (= #{} (:deleted res)))
          (is (= #{:a :b} (set (keys (:failed res))))))
        (finally (delete-dir (File. ^String path)))))))

(deftest a-failed-chunk-is-rolled-back-whole-and-the-others-still-run
  (with-store [store]
    (let [ks (mapv #(vector :p %) (range 2500))
          poison (kk/store-key [:p 500])
          del-in-txn n/del-in-txn]
      (k/multi-assoc store (into {} (map (fn [kk] [kk 1])) ks) {:sync? true})
      (let [res (with-redefs [n/del-in-txn (fn [txn ^bytes kb]
                                             (if (Arrays/equals kb ^bytes poison)
                                               (throw (ex-info "provoked" {}))
                                               (del-in-txn txn kb)))]
                  (p/-batch-delete store ks {:sync? true}))
            first-chunk (set (subvec ks 0 1000))]
        (is (= first-chunk (set (keys (:failed res)))))
        (is (= (set (subvec ks 1000)) (:deleted res)))
        (testing "keys deleted before the failure in the same transaction are back"
          (is (k/exists? store [:p 0] {:sync? true}))
          (is (k/exists? store [:p 999] {:sync? true})))
        (is (not (k/exists? store [:p 1000] {:sync? true})))
        (is (= 1000 (count (k/keys store {:sync? true}))))))))

(deftest duplicate-keys-land-in-one-category
  (with-store [store]
    (k/assoc store :a 1 {:sync? true})
    (let [res (p/-batch-delete store (into [:a] (repeat 1500 :b)) {:sync? true})]
      (is (= {:deleted #{:a :b} :failed {}} res)))))

(deftest keys-equal-under-clojure-equality-are-each-deleted
  (testing "-0.0 and 0.0 are = but two keys in this store"
    (with-store [store]
      (k/assoc store -0.0 :neg {:sync? true})
      (k/assoc store 0.0 :pos {:sync? true})
      (is (= 2 (count (k/keys store {:sync? true}))))
      (let [res (p/-batch-delete store [-0.0 0.0] {:sync? true})]
        (is (= {} (:failed res)))
        (is (= [] (k/keys store {:sync? true})))))))

(deftest instant-keys-delete-at-the-store
  (testing "this store orders Instants; deleting them needs nothing more"
    (with-store [store]
      (let [a (Instant/ofEpochSecond 1) b (Instant/ofEpochSecond 2)]
        (k/assoc store a 1 {:sync? true})
        (k/assoc store b 2 {:sync? true})
        (is (= {:deleted #{a b} :failed {}} (p/-batch-delete store [a b] {:sync? true})))
        (is (= [] (k/keys store {:sync? true})))))))

;;; Through the collector

(deftest sweep-pages-and-deletes-exactly-the-unreachable
  (doseq [versioned? [false true]
          sync? [true false]]
    (with-store [store :versioned? versioned?]
      (let [old (mapv #(vector :old %) (range 23))
            roots #{[:old 4] [:old 17]}
            _ (doseq [kk old] (k/assoc store kk {:k kk} {:sync? true}))
            _ (Thread/sleep 5)
            cutoff (Date.)
            _ (Thread/sleep 5)
            fresh (mapv #(vector :fresh %) (range 5))
            _ (doseq [kk fresh] (k/assoc store kk {:k kk} {:sync? true}))
            pages (atom [])
            batches (atom [])
            key-page k/key-page
            batch-dissoc k/batch-dissoc
            ctx (str "versioned? " versioned? " sync? " sync?)
            deleted (with-redefs [k/keys (fn [& _] (throw (ex-info "full listing" {})))
                                  k/key-page (fn [store cursor opts]
                                               (swap! pages conj (:limit opts))
                                               (key-page store cursor opts))
                                  k/batch-dissoc (fn [store ks opts]
                                                   (swap! batches conj (count ks))
                                                   (batch-dissoc store ks opts))]
                      (if sync?
                        (gc/sweep! store roots cutoff 4 {:sync? true :page-size 3})
                        (let [r (async/<!! (gc/sweep! store roots cutoff 4 {:page-size 3}))]
                          (when (instance? Throwable r) (throw r))
                          r)))]
        (is (= (set (remove roots old)) deleted) ctx)
        (is (= (into roots fresh) (set (map :key (k/keys store {:sync? true})))) ctx)
        (is (<= 10 (count @pages)) (str "28 keys in pages of 3 -- " ctx))
        (is (every? #{3} @pages) ctx)
        (is (seq @batches) (str "deleted through batch-dissoc -- " ctx))
        (is (every? #(<= % 4) @batches) ctx)))))
