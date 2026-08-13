(ns konserve-lmdb.datahike-test
  "Exercises the experimental document secondary index against datahike.
  Run with the :datahike alias."
  (:require [clojure.test :refer [deftest is testing]]
            [datahike.api :as d]
            [datahike.index.secondary :as sec]
            [datahike.index.entity-set :as es]
            [datahike.datom :as dd]
            [konserve-lmdb.datahike :as kd]
            [konserve-lmdb.store :as s]
            [konserve-lmdb.fork :as fork]
            [clojure.java.shell :as shell]
            [clojure.java.io :as cio]
            [boring.core :as boring])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(defn- tmp ^String [] (.toString (Files/createTempDirectory "klmdb-dh" (make-array FileAttribute 0))))

(defn- with-conn [index-paths f]
  (let [base (tmp)
        cfg  {:store {:backend :memory :id (random-uuid)}
              :schema-flexibility :write :keep-history? false}]
    (d/create-database cfg)
    (let [conn (d/connect cfg)]
      (try
        (d/transact conn [{:db/ident :doc/data :db/valueType :db.type/bytes
                           :db/cardinality :db.cardinality/one :db.secondary/only true}])
        (d/transact conn [{:db/ident :idx/docs :db.secondary/type kd/index-type
                           :db.secondary/attrs [:doc/data]
                           :db.secondary/config {:path base :index-paths index-paths}}])
        (f conn base)
        (finally (d/release conn) (d/delete-database cfg))))))

(defn- put-doc! [conn doc]
  (get-in (d/transact conn [{:db/id -1 :doc/data (kd/encode-doc doc)}]) [:tempids -1]))

;; ---------------------------------------------------------------------------

(deftest query-into-documents
  (with-conn [[:address :city] [:age]]
    (fn [conn _base]
      (let [ada  (put-doc! conn {:name "Ada"  :age 30 :address {:city "Berlin"}})
            _bob (put-doc! conn {:name "Bob"  :age 45 :address {:city "Berlin"}})
            _cleo (put-doc! conn {:name "Cleo" :age 55 :address {:city "Oslo"}})]
        (testing "equality on a NESTED path inside an opaque blob"
          (let [berlin (d/q '[:find [?e ...] :where
                              [(konserve-lmdb.datahike/doc= :idx/docs [:address :city] "Berlin") [[?e]]]]
                            @conn)]
            (is (= 2 (count berlin)))
            (is (every? #(instance? Long %) berlin))
            (is (contains? (set berlin) ada))))
        (testing "range on a nested path, ordered, binding the value"
          (let [rows (d/q '[:find ?v ?e :where
                            [(konserve-lmdb.datahike/doc-range :idx/docs [:age] 40 60) [[?e ?v]]]]
                          @conn)]
            (is (= [45 55] (sort (map first rows))))))
        (testing "a value nobody has yields nothing"
          (is (empty? (d/q '[:find [?e ...] :where
                             [(konserve-lmdb.datahike/doc= :idx/docs [:address :city] "Paris") [[?e]]]]
                           @conn))))))))

(deftest arrays-index-each-element
  (with-conn [[:tags]]
    (fn [conn _base]
      (put-doc! conn {:name "a" :tags ["red" "blue"]})
      (put-doc! conn {:name "b" :tags ["blue" "green"]})
      (testing "a contains-query matches any element of the array value"
        (is (= 2 (count (d/q '[:find [?e ...] :where
                               [(konserve-lmdb.datahike/doc= :idx/docs [:tags] "blue") [[?e]]]]
                             @conn))))
        (is (= 1 (count (d/q '[:find [?e ...] :where
                               [(konserve-lmdb.datahike/doc= :idx/docs [:tags] "red") [[?e]]]]
                             @conn))))))))

(deftest retraction-removes-from-index
  (with-conn [[:address :city]]
    (fn [conn _base]
      (let [ada  {:name "Ada" :address {:city "Berlin"}}
            eid  (put-doc! conn ada)
            _bob (put-doc! conn {:name "Bob" :address {:city "Berlin"}})]
        (d/transact conn [[:db/retract eid :doc/data (kd/encode-doc ada)]])
        (let [berlin (set (d/q '[:find [?e ...] :where
                                 [(konserve-lmdb.datahike/doc= :idx/docs [:address :city] "Berlin") [[?e]]]]
                               @conn))]
          (is (not (contains? berlin eid)) "retracted entity is gone from the index")
          (is (= 1 (count berlin))))))))

(deftest sec-value-round-trips
  (with-conn [[:name]]
    (fn [conn _base]
      (let [doc {:name "Ada" :address {:city "Berlin"} :tags ["x" "y"]}
            eid (put-doc! conn doc)
            idx (get-in @conn [:secondary-indices :idx/docs])
            bytes (sec/-sec-value idx :doc/data eid)]
        (is (bytes? bytes))
        (is (= doc (boring/decode bytes)) "the full document is recoverable for backup")))))

(deftest join-guided-by-bitmap
  (with-conn [[:address :city]]
    (fn [conn _base]
      ;; a normal PRIMARY attribute lives alongside the secondary-only document
      (d/transact conn [{:db/ident :person/name :db/valueType :db.type/string
                         :db/cardinality :db.cardinality/one}])
      (d/transact conn [{:person/name "Ada"  :doc/data (kd/encode-doc {:address {:city "Berlin"}})}
                        {:person/name "Bob"  :doc/data (kd/encode-doc {:address {:city "Berlin"}})}
                        {:person/name "Cleo" :doc/data (kd/encode-doc {:address {:city "Oslo"}})}])
      (testing "doc= narrows ?e via its EntityBitSet; the join to a primary attr follows it"
        (is (= #{"Ada" "Bob"}
               (set (d/q '[:find [?n ...] :where
                           [(konserve-lmdb.datahike/doc= :idx/docs [:address :city] "Berlin") [[?e]]]
                           [?e :person/name ?n]]
                         @conn))))))))

(deftest datalog-projection-of-unindexed-field
  (with-conn [[:address :city]]
    (fn [conn _base]
      (d/transact conn [{:doc/data (kd/encode-doc {:name "Ada" :address {:city "Berlin"}})}
                        {:doc/data (kd/encode-doc {:name "Bob" :address {:city "Berlin"}})}
                        {:doc/data (kd/encode-doc {:name "Cleo" :address {:city "Oslo"}})}])
      (testing "doc-project: filter on the indexed city, bind the UN-indexed :name"
        (is (= #{"Ada" "Bob"}
               (set (d/q '[:find [?v ...] :where
                           [(konserve-lmdb.datahike/doc-project :idx/docs [:address :city] "Berlin" [:name]) [[?e ?v]]]]
                         @conn))))))))

(deftest cardinality-one-supersession
  (with-conn [[:address :city]]
    (fn [conn _base]
      (d/transact conn [{:db/ident :person/id :db/valueType :db.type/long
                         :db/unique :db.unique/identity :db/cardinality :db.cardinality/one}])
      (d/transact conn [{:person/id 1 :doc/data (kd/encode-doc {:address {:city "Berlin"}})}])
      ;; re-assoc a new document to the SAME entity: retract-old + assert-new
      (d/transact conn [{:person/id 1 :doc/data (kd/encode-doc {:address {:city "Oslo"}})}])
      (testing "the superseded value is gone from the index; the new one is present"
        (is (empty? (d/q '[:find [?e ...] :where
                           [(konserve-lmdb.datahike/doc= :idx/docs [:address :city] "Berlin") [[?e]]]]
                         @conn)))
        (is (= 1 (count (d/q '[:find [?e ...] :where
                               [(konserve-lmdb.datahike/doc= :idx/docs [:address :city] "Oslo") [[?e]]]]
                             @conn))))))))

;; ---- zero-copy read side (project / project-reduce) ----

(deftest zero-copy-field-projection
  (with-conn [[:address :city]]
    (fn [conn _base]
      (let [doc {:name "Ada" :age 30 :address {:city "Berlin" :zip 10115}}
            eid (put-doc! conn doc)
            idx (get-in @conn [:secondary-indices :idx/docs])]
        (testing "project-field pulls one nested field without decoding the blob"
          (is (= "Berlin" (kd/project-field idx eid [:address :city])))
          (is (= 30 (kd/project-field idx eid [:age])))
          (is (= :none (kd/project-field idx eid [:missing] :none))))
        (testing "project-fields returns several fields at once"
          (is (= {[:name] "Ada" [:address :city] "Berlin"}
                 (kd/project-fields idx eid [[:name] [:address :city]]))))
        (testing "read-doc returns the whole decoded document"
          (is (= doc (kd/read-doc idx eid))))))))

(deftest columnar-aggregate-over-documents
  (with-conn [[:city]]
    (fn [conn _base]
      (doseq [d [{:city "Berlin" :age 30} {:city "Berlin" :age 50}
                 {:city "Oslo" :age 40}]]
        (put-doc! conn d))
      (let [idx (get-in @conn [:secondary-indices :idx/docs])]
        (testing "aggregate: whole-collection sum via project-reduce"
          (is (= 120.0 (kd/aggregate idx [[:age]] (fn [acc [a]] (+ acc (double a))) 0.0))))
        (testing "-columnar-aggregate: group by city, count + avg age"
          (let [rows (sec/-columnar-aggregate idx {:group [:city]
                                                   :agg [[:count :city] [:avg :age]]})
                by-city (into {} (map (juxt :city identity)) rows)]
            (is (= 2 (get-in by-city ["Berlin" :count])))
            (is (= 40.0 (get-in by-city ["Berlin" :avg])))
            (is (= 1 (get-in by-city ["Oslo" :count])))
            (is (= 40.0 (get-in by-city ["Oslo" :avg])))))
        (testing "query-aggregate with a :where filter over the path index"
          (let [rows (kd/query-aggregate idx {:where {:path [:city] :eq "Berlin"}
                                              :group [:city] :agg [[:count :city] [:sum :age]]})]
            (is (= [{:city "Berlin" :count 2 :sum 80.0}] rows))))))))

;; ---- durability + branching, at the index level ----

(deftest durable-flush-and-restore
  (let [base (tmp)
        idx  (sec/create-index kd/index-type
                               {:attrs #{:doc/data} :path base :index-paths [[:city]]} nil)]
    (sec/-transact idx {:datom (dd/datom 1 :doc/data (kd/encode-doc {:city "Berlin"})) :added? true})
    (sec/-transact idx {:datom (dd/datom 2 :doc/data (kd/encode-doc {:city "Oslo"})) :added? true})
    (let [km (sec/-sec-flush idx nil :db)]
      (is (= kd/index-type (:type km)))
      (.close ^java.io.Closeable idx)
      (let [skeleton (sec/create-index kd/index-type {:attrs #{:doc/data} :path base :branch "db"} nil)
            restored (sec/-sec-restore skeleton nil km)]
        (is (= #{1} (set (es/entity-bitset-seq (sec/-search restored {:path [:city] :eq "Berlin"} nil)))))
        (.close ^java.io.Closeable restored)))))

;; ---- ZFS O(1) branch fast-path (environment-gated: SKIPs without the sandbox) ----

(def ^:private zfs-helper
  (or (System/getenv "KLMDB_FORK_HELPER")
      (.getAbsolutePath (cio/file "../konserve-lmdb/bench/klmdb-zfs-mount.sh"))))

(defn- zfs-available? []
  (and (.exists (cio/file zfs-helper))
       (zero? (:exit (shell/sh "zfs" "list" "-H" "rpool/klmdb-lab")))
       (let [{:keys [err]} (shell/sh "sudo" "-n" zfs-helper)]
         (not (re-find #"(?i)password|a terminal is required" (str err))))))

(deftest ^:integration zfs-fork-branch-is-o1-and-isolated
  (if-not (zfs-available?)
    (println "konserve-lmdb.datahike-test: ZFS sandbox/helper absent -- SKIPPING zfs-fork-branch")
    (let [fork-cfg {:pool "rpool" :prefix "klmdb-lab" :mount-base "/klmdb-lab"
                    :mount {:helper zfs-helper}}
          backend  (fork/zfs-backend fork-cfg)
          b1 (str "t" (subs (str (random-uuid)) 0 8))
          b2 (str "t" (subs (str (random-uuid)) 0 8))]
      (try
        (let [idx (sec/create-index kd/index-type
                                    {:attrs #{:doc/data} :fork fork-cfg :branch b1
                                     :index-paths [[:city]]} nil)]
          (sec/-transact idx {:datom (dd/datom 1 :doc/data (kd/encode-doc {:city "Berlin"})) :added? true})
          (let [branched (sec/-sec-branch idx nil b1 b2)]     ; O(1) zfs clone
            (is (= #{1} (set (es/entity-bitset-seq (sec/-search branched {:path [:city] :eq "Berlin"} nil))))
                "the clone sees the parent's data")
            (sec/-transact branched {:datom (dd/datom 9 :doc/data (kd/encode-doc {:city "Berlin"})) :added? true})
            (is (= #{1 9} (set (es/entity-bitset-seq (sec/-search branched {:path [:city] :eq "Berlin"} nil)))))
            (.close ^java.io.Closeable branched)
            (is (= #{1} (set (es/entity-bitset-seq (sec/-search idx {:path [:city] :eq "Berlin"} nil))))
                "the parent is isolated from the clone's later write")
            (.close ^java.io.Closeable idx)))
        (finally
          (doseq [b [b2 b1]] (try (fork/destroy! backend b) (catch Exception _))))))))

(deftest branch-is-isolated
  (let [base (tmp)
        idx  (sec/create-index kd/index-type {:attrs #{:doc/data} :path base :index-paths [[:city]]} nil)]
    (sec/-transact idx {:datom (dd/datom 1 :doc/data (kd/encode-doc {:city "Berlin"})) :added? true})
    (let [branched (sec/-sec-branch idx nil :db :feature)]
      (is (= #{1} (set (es/entity-bitset-seq (sec/-search branched {:path [:city] :eq "Berlin"} nil))))
          "branch sees the parent's data")
      (sec/-transact branched {:datom (dd/datom 9 :doc/data (kd/encode-doc {:city "Berlin"})) :added? true})
      (.close ^java.io.Closeable branched)
      (let [src (s/connect-store (str base "/db") :navigable? true)]
        (try
          (is (empty? (filter (fn [k] (= 9 (nth k 3)))
                              (s/scan-keys src {:prefix [:idx [:city] "Berlin"]})))
              "source branch never saw the fork's later write")
          (finally (s/release-store src)))))))
