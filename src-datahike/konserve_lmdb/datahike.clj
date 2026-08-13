(ns konserve-lmdb.datahike
  "EXPERIMENTAL. A DOCUMENT secondary index for datahike, backed by this store's
  order-preserving keys and boring's zero-copy projection.

  datahike (like Datomic) restricts attribute values to scalars; its AVET indexes
  those scalars but cannot look INSIDE a structured value. This turns a datahike
  attribute into a queryable EDN document: the whole document is stored as one
  boring blob, and selected nested paths are indexed so datalog can query into it.

  ## How the document reaches us

  Declare the attribute `:db.type/bytes` + `:db.secondary/only true` and store the
  boring-encoded document under it (see `encode-doc`). Under `:db.secondary/only`
  datahike keeps ONLY a content hash in the primary EAVT/AEVT/AVET and hands the
  FULL value to this index -- so the document lives only here, and the primary
  stays lean. (Verified: a `:db.type/bytes` value passes schema-on-write
  validation, and `hasch` over the bytes is content-stable, so identical
  documents dedup and retraction re-finds them by hash.)

  ## Storage (one konserve-lmdb store per branch, navigable)

      [:doc  <hash>]               -> the decoded document (navigable blob)
      [:idx  <path> <value> <eid>] -> <hash>     ORDERED path index (range/eq)
      [:e    <eid>]                -> <hash>     eid -> doc (backup, update, retract)
      [:rc   <hash>]               -> refcount   blob GC

  `<hash>` is `(str (hasch/uuid bytes))`, the SAME hash datahike stores in the
  primary. The `[:idx ...]` range is order-preserving, so it lives in LMDB's
  B-tree in value order -- prefix and range scans are cheap. The `[:doc ...]`
  range is content-addressed (random keys), the cost of dedup.

  ## Retraction

  On retract datahike hands us the HASH, not the document, so we recover the doc
  from `[:doc hash]` and re-project the indexed paths to know which `[:idx ...]`
  entries to delete. The blob store is therefore also the reverse map.

  ## Queries (datalog, via datahike's external-engine)

      [(konserve-lmdb.datahike/doc= :idx [:address :city] \"Berlin\") [[?e]]]
      [(konserve-lmdb.datahike/doc-range :idx [:age] 30 60) [[?e ?v]]]

  ## Config (`:db.secondary/config`)

      :path         base directory for the index stores (required)
      :index-paths  the document paths to index, e.g. [[:address :city] [:name]]

  ## Limitations (experimental)

  * Cardinality-one document attributes. Attribute-ident mode only.
  * Indexed path values must be konserve-lmdb-orderable scalars (or sequences of
    them -- each element is indexed, enabling contains-queries); a path landing on
    a map is skipped.
  * `-sec-value` re-encodes the document with `encode-doc`; for byte-stable backup
    the document must have been stored via `encode-doc` in the first place."
  (:require [konserve.core :as k]
            [konserve-lmdb.store :as s]
            [datahike.index.secondary :as sec]
            [datahike.index.entity-set :as es]
            [boring.core :as boring]
            [hasch.core :as hasch]
            [clojure.java.io :as io])
  (:import [java.io Closeable File]
           [datahike.datom Datom]))

(set! *warn-on-reflection* true)

(def ^:const index-type
  "Dispatch keyword; namespace-qualified so datahike auto-requires this ns."
  :konserve-lmdb.datahike/ordered)

;; ---------------------------------------------------------------------------
;; Document encoding

(defn encode-doc
  "Boring-encode an EDN document to the byte[] to store under a
  `:db.type/bytes :db.secondary/only` attribute. Deterministic, so the content
  hash is stable across writers."
  ^bytes [doc]
  (boring/encode doc))

(defn- doc-hash [^bytes bytes] (str (hasch/uuid bytes)))

;; ---------------------------------------------------------------------------
;; Store-per-branch plumbing

(defn- branch-name [branch]
  (let [s (if (keyword? branch) (name branch) (str branch))]
    (when (or (empty? s) (re-find #"[/\\.]" s))
      (throw (ex-info (str "konserve-lmdb.datahike: unsafe branch name " (pr-str branch))
                      {:branch branch})))
    s))

(defn- branch-path ^String [base branch]
  (.getPath (io/file base (branch-name branch))))

(defn- open-branch-store [base branch]
  ;; navigable: reads project a document field zero-copy.
  (s/connect-store (branch-path base branch) :navigable? true))

;; ---------------------------------------------------------------------------
;; Path projection

(defn- orderable?
  "A value konserve-lmdb.keys can order (so it can be a key component)."
  [v]
  (or (nil? v) (boolean? v) (string? v) (keyword? v) (symbol? v)
      (integer? v) (float? v) (double? v) (uuid? v) (inst? v)))

(defn- path-values
  "The value(s) to index for `doc` at `path`: a lone orderable scalar, or each
  orderable element of a sequential value. A map (or unorderable) yields none."
  [doc path]
  (let [v (get-in doc path)]
    (cond
      (sequential? v) (filterv orderable? v)
      (orderable? v)  [v]
      :else           [])))

(defn- idx-range
  "A konserve-lmdb range-spec over `[:idx path value eid]`. Equality is a prefix
  scan; a range stays within the path prefix and bounds the value with a cursor
  predicate (konserve-lmdb forbids :prefix together with :from/:to)."
  [path eq from to]
  (if (some? eq)
    {:prefix [:idx path eq]}
    {:prefix [:idx path]
     :key-pred (fn [kk]
                 (let [v (nth kk 2)]
                   (and (or (nil? from) (>= (compare v from) 0))
                        (or (nil? to) (<= (compare v to) 0)))))}))

;; ---------------------------------------------------------------------------
;; The index

(declare release-store-quietly copy-branch! index-doc! unindex-doc!)

(defrecord DocIndex [store base branch attrs index-paths]
  sec/ISecondaryIndex
  (-search [_ {:keys [path eq from to]} entity-filter]
    (let [range (idx-range path eq from to)]
      (es/entity-bitset-from-longs
       (into []
             (comp (map (fn [kk] (nth kk 3)))
                   (filter (fn [eid] (or (nil? entity-filter)
                                         (es/entity-bitset-contains? entity-filter (long eid)))))
                   (map long))
             (s/scan-keys store range)))))

  (-estimate [_ {:keys [path eq]}]
    (long (count (s/scan-keys store (if (some? eq) {:prefix [:idx path eq]} {:prefix [:idx path]})))))

  (-can-order? [_ _attr _direction]
    ;; ordering is by the indexed path's value, either direction; a query names
    ;; the path, so this is always answerable for an indexed path.
    true)

  (-slice-ordered [_ {:keys [path eq from to] :as _qs} entity-filter _attr direction limit]
    (let [range (cond-> (idx-range path eq from to)
                  (= :desc direction) (assoc :reverse? true)
                  limit (assoc :limit limit))]
      (into []
            (comp (filter (fn [kk] (or (nil? entity-filter)
                                       (es/entity-bitset-contains? entity-filter (long (nth kk 3))))))
                  (map (fn [kk] {:entity-id (long (nth kk 3)) :value (nth kk 2)})))
            (s/scan-keys store range))))

  (-indexed-attrs [_] attrs)

  (-transact [this {:keys [^Datom datom added?]}]
    (let [a (.-a datom) e (.-e datom)]
      (when (contains? attrs a)
        (if added?
          (index-doc! this e (.-v datom))
          (unindex-doc! this e (str (.-v datom))))))
    this)

  sec/ISecondaryScannable
  (-sec-value [_ _attr eid]
    ;; The full value for [attr eid]: the document, re-encoded (see encode-doc).
    (when-let [h (k/get store [:e eid] nil {:sync? true})]
      (when-let [doc (k/get store [:doc h] nil {:sync? true})]
        (encode-doc doc))))

  sec/IVersionedSecondaryIndex
  (-sec-flush [_ _store branch']
    {:type index-type :path base :branch (branch-name branch')
     :attrs attrs :index-paths index-paths})

  (-sec-restore [_ _store key-map]
    (->DocIndex (open-branch-store (:path key-map) (:branch key-map))
                (:path key-map) (:branch key-map)
                (or (:attrs key-map) attrs) (or (:index-paths key-map) index-paths)))

  (-sec-branch [this _store from-branch new-branch]
    (release-store-quietly this)
    (copy-branch! base from-branch new-branch)
    (->DocIndex (open-branch-store base new-branch) base (branch-name new-branch) attrs index-paths))

  (-sec-mark [_] #{})                    ; external storage

  Closeable
  (close [_] (try (s/release-store store) (catch Exception _))))

;; ---- document maintenance (need the record in scope) ----------------------

(defn- index-doc! [^DocIndex idx eid ^bytes bytes]
  (let [store (:store idx)
        doc   (boring/decode bytes)
        h     (doc-hash bytes)]
    (k/assoc store [:doc h] doc {:sync? true})
    (k/assoc store [:e eid] h {:sync? true})
    (k/assoc store [:rc h] (inc (long (or (k/get store [:rc h] nil {:sync? true}) 0))) {:sync? true})
    (doseq [path (:index-paths idx)
            v    (path-values doc path)]
      (k/assoc store [:idx path v eid] h {:sync? true}))))

(defn- unindex-doc! [^DocIndex idx eid h]
  (let [store (:store idx)]
    (when-let [doc (k/get store [:doc h] nil {:sync? true})]
      (doseq [path (:index-paths idx)
              v    (path-values doc path)]
        (k/dissoc store [:idx path v eid] {:sync? true})))
    (k/dissoc store [:e eid] {:sync? true})
    (let [rc (dec (long (or (k/get store [:rc h] nil {:sync? true}) 0)))]
      (if (<= rc 0)
        (do (k/dissoc store [:doc h] {:sync? true})
            (k/dissoc store [:rc h] {:sync? true}))
        (k/assoc store [:rc h] rc {:sync? true})))))

(defn- release-store-quietly [^DocIndex idx]
  (try (s/release-store (:store idx)) (catch Exception _)))

(defn- copy-branch!
  "Portable physical fork: copy the from-branch store directory to the new one."
  [base from new]
  (let [src (io/file (branch-path base from))
        dst (io/file (branch-path base new))]
    (when (.exists dst)
      (throw (ex-info (str "konserve-lmdb.datahike: branch store already exists: " dst) {:branch new})))
    (.mkdirs dst)
    (doseq [^File f (.listFiles src)]
      (io/copy f (io/file dst (.getName f))))))

;; ---------------------------------------------------------------------------
;; Registration

(defn- ->skeleton [config _db]
  (let [attrs (set (:attrs config))
        base  (or (:path config)
                  (throw (ex-info "konserve-lmdb.datahike: :db.secondary/config must supply :path"
                                  {:config config})))
        branch (branch-name (or (:branch config) :db))]
    (->DocIndex (open-branch-store base branch) base branch attrs
                (vec (:index-paths config)))))

(sec/register-index-type! index-type ->skeleton)

(defmethod sec/branch-from-key-map index-type
  [key-map _store from-branch new-branch]
  (copy-branch! (:path key-map) from-branch new-branch)
  (assoc key-map :branch (branch-name new-branch)))

;; ---------------------------------------------------------------------------
;; Datalog entry points (external-engine)

(defn ^{:datahike/external-engine
        {:index-key 0 :binding-columns [:entity-id] :input-vars :all-bound
         :query-spec-fn (fn [args] {:path (nth args 0) :eq (nth args 1)})
         :cost-model (fn [_db _idx _args _n] {:estimated-card 10})}}
  doc=
  "Datalog: `[(konserve-lmdb.datahike/doc= :idx <path> <value>) [[?e]]]`.
  Binds ?e to every entity whose document has <value> at <path>. Planner marker."
  [& _] true)

(defn ^{:datahike/external-engine
        {:index-key 0 :binding-columns [:entity-id :value] :input-vars :all-bound
         :query-spec-fn (fn [args] {:path (nth args 0) :from (nth args 1) :to (nth args 2)})
         :cost-model (fn [_db _idx _args _n] {:estimated-card 50})}}
  doc-range
  "Datalog: `[(konserve-lmdb.datahike/doc-range :idx <path> <lo> <hi>) [[?e ?v]]]`.
  Binds ?e and the <path> value ?v for documents whose <path> is in [lo, hi],
  ascending. Planner marker."
  [& _] true)
