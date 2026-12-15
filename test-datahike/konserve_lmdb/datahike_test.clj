(ns konserve-lmdb.datahike-test
  "Exercises the experimental document secondary index against datahike.
  Run with the :datahike alias."
  (:require [clojure.test :refer [deftest is testing]]
            [clojure.core.async :as async]
            [datahike.api :as d]
            [datahike.index.secondary :as sec]
            [datahike.index.entity-set :as es]
            [datahike.datom :as dd]
            [konserve-lmdb.datahike :as kd]
            [clojure.java.io :as cio]
            [boring.core :as boring]
            [hasch.core :as hasch])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]
           [java.util Arrays]))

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
            input (kd/encode-doc doc)
            eid (get-in (d/transact conn [{:db/id -1 :doc/data input}])
                        [:tempids -1])
            idx (get-in @conn [:secondary-indices :idx/docs])
            bytes (sec/-sec-value idx :doc/data eid)
            primary-hash (d/q '[:find ?v . :in $ ?e
                                :where [?e :doc/data ?v]] @conn eid)]
        (is (bytes? bytes))
        (is (= doc (boring/decode bytes)) "the full document is recoverable for backup")
        (is (Arrays/equals input bytes)
            "secondary-only backup preserves the exact deterministic Boring bytes")
        (is (= (str (hasch/uuid input)) (str (hasch/uuid bytes))
               (str primary-hash))
            "the restored bytes reproduce the exact primary content hash")))))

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

;; ---- immutable generation lifecycle ---------------------------------------

(defn- eids [idx city]
  (set (es/entity-bitset-seq (sec/-search idx {:path [:city] :eq city} nil))))

(defn- freeze-with [idx reports]
  (let [transient-index (sec/-as-transient idx)]
    (doseq [report reports]
      (sec/-transact! transient-index report))
    (sec/-persistent! transient-index)))

(defn- add-report [eid city]
  {:datom (dd/datom eid :doc/data (kd/encode-doc {:city city})) :added? true})

(defn- prepare! [idx]
  (async/<!! (sec/-sec-prepare idx {:attempt-id (random-uuid)})))

(defn- release! [preparation status]
  (async/<!! (sec/-sec-release preparation {:status status})))

(defn- unsafe-gc! [base generation-ids]
  ((ns-resolve 'konserve-lmdb.datahike 'sweep-generations-unsafe!)
   base generation-ids))

(defn- failure-data [f]
  (try
    (f)
    nil
    (catch clojure.lang.ExceptionInfo failure
      (ex-data failure))))

(deftest legacy-mutable-root-fails-closed
  (let [base (tmp)
        skeleton (sec/create-index kd/index-type
                                   {:attrs #{:doc/data}
                                    :path base
                                    :index-paths [[:city]]}
                                   nil)
        legacy-key-map {:type kd/index-type
                        :path base
                        :branch "db"
                        :attrs #{:doc/data}
                        :index-paths [[:city]]}
        data (failure-data #(sec/-sec-restore skeleton nil legacy-key-map))]
    (is (= :invalid-secondary-generation-key-map (:type data)))
    (is (not (.exists (cio/file base "generations")))
        "refusing the mutable root does not create or relabel a generation")))

(deftest durable-adapter-registers-external-gc-root
  (let [generation-id (random-uuid)
        base (.getCanonicalPath (cio/file (tmp)))
        key-map {:type kd/index-type
                 :format-version 1
                 :storage-owner :external
                 :generation-strategy :full-lmdb-compact-copy
                 :path base
                 :generation-id (str generation-id)
                 :attrs #{:doc/data}
                 :index-paths [[:city]]}]
    (is (= #{} (sec/mark-from-key-map key-map nil))
        "an external generation marks nothing in Datahike's primary store")
    (is (= {:secondary-type kd/index-type
            :external-store-id base
            :generation-id generation-id}
           (sec/external-root-from-key-map key-map)))))

(deftest exact-restore-and-divergent-generations
  (let [base (tmp)
        skeleton (sec/create-index kd/index-type
                                   {:attrs #{:doc/data} :path base :index-paths [[:city]]} nil)
        parent (freeze-with skeleton [(add-report 1 "Berlin")])
        parent-preparation (prepare! parent)]
    (release! parent-preparation :committed)
    (let [left (freeze-with parent [(add-report 2 "Oslo")])
          right (freeze-with parent [(add-report 3 "Paris")])
          left-preparation (prepare! left)
          right-preparation (prepare! right)]
      (release! left-preparation :committed)
      (release! right-preparation :committed)
      (let [left-key (sec/-sec-generation-key-map left)
            right-key (sec/-sec-generation-key-map right)
            restored-left (sec/-sec-restore skeleton nil left-key)]
        (try
          (is (not= (:generation-id left-key) (:generation-id right-key)))
          (is (= #{1} (eids parent "Berlin")) "the rooted predecessor never changes")
          (is (= #{2} (eids left "Oslo")))
          (is (empty? (eids left "Paris")))
          (is (= #{3} (eids right "Paris")))
          (is (= #{1} (eids restored-left "Berlin")))
          (is (= #{2} (eids restored-left "Oslo")) "restore opens exactly the named generation")
          (is (kd/verify-generation! left-key))
          (.close ^java.io.Closeable restored-left)
          (is (= #{2} (eids left "Oslo"))
              "closing a second exact restore retains the shared generation mmap")
          (finally
            (.close ^java.io.Closeable restored-left)
            (.close ^java.io.Closeable right)
            (.close ^java.io.Closeable left)
            (.close ^java.io.Closeable parent)))))))

(deftest aborted-preparation-is-private-and-release-is-idempotent
  (let [base (tmp)
        skeleton (sec/create-index kd/index-type
                                   {:attrs #{:doc/data} :path base :index-paths [[:city]]} nil)
        candidate (freeze-with skeleton [(add-report 1 "Berlin")])
        preparation (prepare! candidate)
        key-map (sec/-sec-generation-key-map candidate)
        generation-dir (cio/file (:path key-map) "generations" (:generation-id key-map))]
    (is (.isDirectory generation-dir))
    (release! preparation :aborted)
    (release! preparation :aborted)
    (is (not (.exists generation-dir)) "a failed primary commit never publishes the candidate")
    (is (thrown? clojure.lang.ExceptionInfo (kd/verify-generation! key-map)))
    (.close ^java.io.Closeable candidate)))

(deftest no-op-preparation-does-not-own-the-rooted-predecessor
  (let [base (tmp)
        skeleton (sec/create-index kd/index-type
                                   {:attrs #{:doc/data} :path base :index-paths [[:city]]} nil)
        predecessor (freeze-with skeleton [(add-report 1 "Berlin")])
        first-preparation (prepare! predecessor)]
    (release! first-preparation :committed)
    (try
      (doseq [outcome [:aborted :unknown]]
        (let [preparation (prepare! predecessor)
              prepared (sec/-sec-generation-index preparation)]
          (is (not (identical? predecessor prepared))
              "a no-op DB transition owns a distinct logical mmap lease")
          (release! preparation outcome)
          (is (= #{1} (eids predecessor "Berlin"))
              (str outcome " cleanup cannot close the predecessor DB"))))
      (finally
        (.close ^java.io.Closeable predecessor)))))

(deftest failed-datahike-transaction-does-not-create-a-generation
  (with-conn [[:city]]
    (fn [conn base]
      (let [eid (put-doc! conn {:city "Berlin"})
            generations (cio/file base "generations")
            before (count (or (seq (.listFiles generations)) []))]
        (is (thrown? clojure.lang.ExceptionInfo
                     (d/transact conn [[:db/add eid :doc/data
                                        (kd/encode-doc {:city "Oslo"})]
                                       [:db/add -1 :doc/data :not-bytes]])))
        (is (= before (count (or (seq (.listFiles generations)) [])))
            "validation failure occurs before the buffered delta is sealed")
        (is (= #{eid}
               (set (d/q '[:find [?e ...] :where
                           [(konserve-lmdb.datahike/doc= :idx/docs [:city] "Berlin") [[?e]]]]
                         @conn))))
        (is (empty? (d/q '[:find [?e ...] :where
                           [(konserve-lmdb.datahike/doc= :idx/docs [:city] "Oslo") [[?e]]]]
                         @conn)))))))

(deftest generation-gc-fails-closed-and-preserves-authoritative-roots
  (let [base (tmp)
        skeleton (sec/create-index kd/index-type
                                   {:attrs #{:doc/data} :path base :index-paths [[:city]]} nil)
        first-index (freeze-with skeleton [(add-report 1 "Berlin")])
        first-preparation (prepare! first-index)]
    (release! first-preparation :committed)
    (let [second-index (freeze-with first-index [(add-report 2 "Oslo")])
          second-preparation (prepare! second-index)
          first-id (:generation-id (sec/-sec-generation-key-map first-index))
          second-key (sec/-sec-generation-key-map second-index)
          second-id (:generation-id second-key)]
      (is (= :konserve-lmdb.datahike/gc-coordinator-required
             (:type (failure-data #(kd/gc-generations! base #{first-id}))))
          "a caller-supplied set is not accepted as an authoritative root snapshot")
      (is (= :konserve-lmdb.datahike/gc-in-flight
             (:type (failure-data #(unsafe-gc! base #{first-id}))))
          "Konserve's canonical per-store guard has its own exact refusal reason")
      (release! second-preparation :unknown)
      (let [restored-second (sec/-sec-restore skeleton nil second-key)]
        (try
          (is (= :konserve-lmdb.datahike/gc-generation-open
                 (:type (failure-data #(unsafe-gc! base #{first-id}))))
              "an open unrooted mmap is refused independently after the guard clears")
          (finally
            (.close ^java.io.Closeable restored-second))))
      (is (= {:retained #{first-id} :deleted #{second-id}}
             (unsafe-gc! base #{first-id})))
      (is (kd/verify-generation! (sec/-sec-generation-key-map first-index)))
      (is (not (.exists (cio/file base "generations" second-id))))
      (.close ^java.io.Closeable second-index)
      (.close ^java.io.Closeable first-index))))

(deftest generation-gc-refuses-ambiguous-traversal
  (let [base (tmp)
        skeleton (sec/create-index kd/index-type
                                   {:attrs #{:doc/data} :path base :index-paths [[:city]]} nil)
        index (freeze-with skeleton [(add-report 1 "Berlin")])
        preparation (prepare! index)
        generation-id (:generation-id (sec/-sec-generation-key-map index))]
    (release! preparation :committed)
    (let [unexpected (cio/file base "generations" "not-a-generation")]
      (is (.createNewFile unexpected))
      (is (thrown? clojure.lang.ExceptionInfo
                   (unsafe-gc! base #{generation-id})))
      (is (kd/verify-generation! (sec/-sec-generation-key-map index))
          "traversal failure occurs before any deletion"))
    (.close ^java.io.Closeable index)))

(deftest atomic-generation-move-forces-both-parent-directories
  (let [base (cio/file (tmp))
        workspace (cio/file base (str ".preparing-" (random-uuid)))
        destination-parent (cio/file base "generations")
        generation (cio/file destination-parent (str (random-uuid)))
        observations (atom [])
        force-var (ns-resolve 'konserve-lmdb.datahike
                              '*force-generation-directory!*)]
    (is (.mkdirs workspace))
    (with-bindings {force-var
                    (fn [directory]
                      (swap! observations conj
                             [(.getCanonicalPath ^java.io.File directory)
                              (.exists workspace)
                              (.exists generation)]))}
      ((ns-resolve 'konserve-lmdb.datahike 'move-workspace!)
       workspace generation))
    (is (= [[(.getCanonicalPath workspace) true false]
            [(.getCanonicalPath base) true false]
            [(.getCanonicalPath destination-parent) false true]
            [(.getCanonicalPath base) false true]]
           @observations)
        "the LMDB base and parent are durable before rename, then both rename parents are forced")))
