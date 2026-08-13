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
            [konserve-lmdb.fork :as fork]
            [boring.core :as boring]
            [hasch.core :as hasch]
            [clojure.java.io :as io])
  (:import [java.io Closeable]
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

(defn- ->backend
  "Build a konserve-lmdb.fork ZFS backend from a `:fork` config map, or nil for
  the portable (directory-copy) mode. Present -> branches are O(1) ZFS clones."
  [fork-config]
  (when fork-config (fork/zfs-backend fork-config)))

(defn- store-dir ^String [base branch fork-backend]
  (if fork-backend
    (fork/store-path fork-backend (branch-name branch))
    (branch-path base branch)))

(defn- open-branch-store [base branch fork-backend]
  ;; Provision the branch store, then connect navigable (reads project a field
  ;; zero-copy). Fork mode creates+mounts a ZFS dataset first; portable mode
  ;; lets connect-store create the directory.
  (let [bn (branch-name branch)]
    (when (and fork-backend (not (some #{bn} (fork/stores fork-backend))))
      (fork/init-store! fork-backend bn))
    (s/connect-store (store-dir base branch fork-backend) :navigable? true)))

(defn- clone-or-copy!
  "Create the `new` branch store from `from`. With a fork backend this is an
  O(1) ZFS clone, safe on a live store; otherwise a hot, consistent LMDB copy
  (`compact!`). `from-store` is the live store when the caller has one open
  (avoids reopening and never disturbs it), else nil."
  [base from new fork-backend from-store]
  (let [fb (branch-name from) nn (branch-name new)]
    (if fork-backend
      (fork/fork! fork-backend fb nn)
      (let [dst (branch-path base nn)]
        (when (.exists (io/file dst))
          (throw (ex-info (str "konserve-lmdb.datahike: branch store already exists: " dst)
                          {:branch new})))
        (.mkdirs (io/file dst))
        (if from-store
          (s/compact! from-store dst)
          (let [st (s/connect-store (branch-path base fb) :navigable? true)]
            (try (s/compact! st dst) (finally (s/release-store st)))))
        dst))))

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

(declare index-doc! unindex-doc! columnar-aggregate eid->hash project-hash)

(defrecord DocIndex [store base branch attrs index-paths fork-backend]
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

  (-slice-ordered [this {:keys [path eq from to project] :as _qs} entity-filter _attr direction limit]
    (let [range (cond-> (idx-range path eq from to)
                  (= :desc direction) (assoc :reverse? true)
                  limit (assoc :limit limit))
          keep? (fn [eid] (or (nil? entity-filter)
                              (es/entity-bitset-contains? entity-filter (long eid))))]
      (if project
        ;; `:project` binds a DIFFERENT field per matched doc: `scan` yields the
        ;; row's content hash, and we project the requested path from it
        ;; zero-copy. This is the datalog SELECT of an un-indexed field.
        (into []
              (comp (filter (fn [[kk _h]] (keep? (nth kk 3))))
                    (map (fn [[kk h]] {:entity-id (long (nth kk 3))
                                       :value (project-hash this h project nil)})))
              (s/scan store range))
        (into []
              (comp (filter (fn [kk] (keep? (nth kk 3))))
                    (map (fn [kk] {:entity-id (long (nth kk 3)) :value (nth kk 2)})))
              (s/scan-keys store range)))))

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

  sec/IColumnarAggregate
  ;; group-by / aggregate pushed straight into konserve-lmdb `project-reduce`:
  ;; one zero-copy pass over the documents, projecting only the named fields.
  (-columnar-aggregate [this query-spec]
    (columnar-aggregate this query-spec nil))
  (-columnar-aggregate [this query-spec entity-filter]
    (columnar-aggregate this query-spec
                        (when entity-filter (mapv long (es/entity-bitset-seq entity-filter)))))

  sec/IVersionedSecondaryIndex
  (-sec-flush [_ _store branch']
    {:type index-type :path base :branch (branch-name branch')
     :attrs attrs :index-paths index-paths :fork fork-backend})

  (-sec-restore [_ _store key-map]
    (let [fb (or fork-backend (:fork key-map))]
      (->DocIndex (open-branch-store (:path key-map) (:branch key-map) fb)
                  (:path key-map) (:branch key-map)
                  (or (:attrs key-map) attrs) (or (:index-paths key-map) index-paths) fb)))

  ;; Branch WITHOUT disturbing this (from-branch) store: an O(1) ZFS clone, or a
  ;; hot LMDB copy of the live env. datahike keeps using `this` after branch!.
  (-sec-branch [_ _store from-branch new-branch]
    (clone-or-copy! base from-branch new-branch fork-backend store)
    (->DocIndex (open-branch-store base new-branch fork-backend)
                base (branch-name new-branch) attrs index-paths fork-backend))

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

;; ---------------------------------------------------------------------------
;; Registration

(defn- ->skeleton [config _db]
  (let [attrs (set (:attrs config))
        base  (or (:path config) (get-in config [:fork :mount-base])
                  (throw (ex-info "konserve-lmdb.datahike: :db.secondary/config must supply :path (or :fork)"
                                  {:config config})))
        branch (branch-name (or (:branch config) :db))
        fb     (->backend (:fork config))]
    (->DocIndex (open-branch-store base branch fb) base branch attrs
                (vec (:index-paths config)) fb)))

(sec/register-index-type! index-type ->skeleton)

(defmethod sec/branch-from-key-map index-type
  [key-map _store from-branch new-branch]
  (clone-or-copy! (:path key-map) from-branch new-branch (:fork key-map) nil)
  (assoc key-map :branch (branch-name new-branch)))

;; ---------------------------------------------------------------------------
;; Read side -- exploit konserve-lmdb's zero-copy projection APIs.
;;
;; All documents share the `[:doc ...]` prefix, so `project-reduce` over that
;; prefix is ONE contiguous scan of the whole collection -- the shape those APIs
;; are fastest at. A single field of one document is a `project` over the
;; one-key `[:doc <hash>]` range: it reads that field WITHOUT decoding the blob.

(defn- eid->hash [^DocIndex idx eid]
  (k/get (:store idx) [:e eid] nil {:sync? true}))

(defn- project-hash
  "Zero-copy projection of `path` from the document at content `h`, or `nf`."
  [^DocIndex idx h path nf]
  (let [res (s/project (:store idx) {:prefix [:doc h]} path nf)]
    (if-let [row (first res)] (second row) nf)))

(defn read-doc
  "The whole decoded document for `eid`, or nil. Decodes the blob."
  [^DocIndex idx eid]
  (when-let [h (eid->hash idx eid)]
    (k/get (:store idx) [:doc h] nil {:sync? true})))

(defn project-field
  "Zero-copy read of one nested `path` from `eid`'s document, or `not-found`.
  Reads just that field out of the stored blob via konserve-lmdb `project` --
  it never materialises the whole document."
  ([idx eid path] (project-field idx eid path nil))
  ([^DocIndex idx eid path not-found]
   (if-let [h (eid->hash idx eid)]
     (project-hash idx h path not-found)
     not-found)))

(defn project-fields
  "A map of `path -> value` for several nested paths of `eid`'s document,
  each read zero-copy. Absent paths map to `not-found`."
  ([idx eid paths] (project-fields idx eid paths nil))
  ([^DocIndex idx eid paths not-found]
   (if-let [h (eid->hash idx eid)]
     (into {} (map (fn [p] [p (project-hash idx h p not-found)])) paths)
     {})))

(defn aggregate
  "Zero-copy columnar reduce over documents, via konserve-lmdb `project-reduce`.
  `paths` is a vector of get-in paths; `f` is `(fn [acc vals] acc)` where `vals`
  is a vector with one projected value per path (in order, nil where absent).

  With no `eids`, scans the WHOLE collection in a single pass, projecting only
  the named fields (`project-reduce` over the `[:doc]` prefix). Given an `eids`
  seq (e.g. from a `-search`), restricts to those documents via per-document
  `project` point-reads."
  ([idx paths f init] (aggregate idx paths f init nil))
  ([^DocIndex idx paths f init eids]
   (if (nil? eids)
     (s/project-reduce (:store idx) {:prefix [:doc] :keys? false} (vec paths) f init)
     (reduce (fn [acc eid]
               (if-let [h (eid->hash idx eid)]
                 (f acc (mapv #(project-hash idx h % nil) paths))
                 acc))
             init eids))))

;; -- IColumnarAggregate: {:group [col...] :agg [[op col]...]} over `aggregate`.
;; A `col` is a document path (a vector), or a bare keyword treated as [kw].
;; ops: :count :sum :min :max :avg.

(defn- col->path [c] (if (sequential? c) (vec c) [c]))

(defn- agg-step [op acc v]
  (case op
    :count (inc (long (or acc 0)))
    :sum   (+ (double (or acc 0)) (double (or v 0)))
    :min   (if (nil? acc) v (if (neg? (compare v acc)) v acc))
    :max   (if (nil? acc) v (if (pos? (compare v acc)) v acc))
    :avg   (let [[s c] (or acc [0.0 0])] [(+ s (double (or v 0))) (inc (long c))])))

(defn- agg-final [op acc]
  (if (= op :avg)
    (let [[s c] (or acc [0.0 0])] (when (pos? (long c)) (/ s c)))
    acc))

(defn- columnar-aggregate [^DocIndex idx {:keys [group agg]} eids]
  (let [gpaths (mapv col->path group)
        ops    (mapv first agg)
        apaths (mapv (fn [[_ c]] (col->path c)) agg)
        paths  (into gpaths apaths)
        ng     (count gpaths)
        na     (count agg)
        grouped (aggregate idx paths
                           (fn [m vals]
                             (let [gk  (vec (subvec vals 0 ng))
                                   avs (subvec vals ng)]
                               (update m gk
                                       (fn [accs]
                                         (let [accs (or accs (vec (repeat na nil)))]
                                           (mapv (fn [i] (agg-step (nth ops i) (nth accs i) (nth avs i)))
                                                 (range na)))))))
                           {} eids)]
    (mapv (fn [[gk accs]]
            (merge (zipmap group gk)
                   (into {} (map-indexed (fn [i [op _c]] [op (agg-final op (nth accs i))]) agg))))
          grouped)))

(defn query-aggregate
  "Group-by / aggregate over documents, optionally filtered — the public
  aggregate entry point.

     (query-aggregate idx {:where {:path [:address :city] :eq \"Berlin\"}
                           :group [:dept]
                           :agg   [[:count :dept] [:avg :salary]]})

  `:where` (a `-search` spec: `:path` with `:eq`, or `:from`/`:to`) narrows to
  matching documents via the ordered path index; without it the aggregate runs
  over the WHOLE collection in one zero-copy `project-reduce` pass. `:group`/
  `:agg` columns are document paths (a bare keyword means a top-level field);
  ops are :count :sum :min :max :avg. Returns a seq of result maps."
  [^DocIndex idx {:keys [where group agg]}]
  (let [eids (when where
               (mapv long (es/entity-bitset-seq (sec/-search idx where nil))))]
    (columnar-aggregate idx {:group group :agg agg} eids)))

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

(defn ^{:datahike/external-engine
        {:index-key 0 :binding-columns [:entity-id :value] :input-vars :all-bound
         :query-spec-fn (fn [args] {:path (nth args 0) :eq (nth args 1) :project (nth args 2)})
         :cost-model (fn [_db _idx _args _n] {:estimated-card 10})}}
  doc-project
  "Datalog: `[(konserve-lmdb.datahike/doc-project :idx <filter-path> <value> <project-path>) [[?e ?v]]]`.
  For every document with <value> at <filter-path>, binds ?e and ?v = the
  document's value at <project-path> -- read zero-copy, so the projected field
  need not be indexed. Planner marker."
  [& _] true)
