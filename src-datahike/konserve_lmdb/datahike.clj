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

  ## Storage (one immutable konserve-lmdb store per generation, navigable)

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

  Every touched transaction currently seals a full LMDB compact-copy. This is
  intentionally portable and correct, but not the intended long-term write
  amplification. A physical snapshot backend may optimize the copy later
  without changing the exact-generation key-map or publication protocol.

  ## Limitations (experimental)

  * Cardinality-one document attributes. Attribute-ident mode only.
  * Indexed path values must be konserve-lmdb-orderable scalars (or sequences of
    them -- each element is indexed, enabling contains-queries); a path landing on
    a map is skipped.
  * `-sec-value` re-encodes the document with `encode-doc`; for byte-stable backup
    the document must have been stored via `encode-doc` in the first place."
  (:require [konserve.core :as k]
            [konserve.gc-guard :as gc-guard]
            [konserve-lmdb.store :as s]
            [konserve-lmdb.native :as n]
            [datahike.index.secondary :as sec]
            [datahike.index.entity-set :as es]
            [boring.core :as boring]
            [hasch.core :as hasch]
            [clojure.core.async :as async]
            [clojure.java.io :as io]
            [clojure.set :as set])
  (:import [java.io Closeable File]
           [java.nio.channels FileChannel]
           [java.nio.file Files AtomicMoveNotSupportedException StandardCopyOption StandardOpenOption]
           [java.util UUID]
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
;; Immutable-generation plumbing

(def ^:private generation-format-version 1)
(def ^:private generation-meta-key ::generation)
(defonce ^:private open-generation-stores (atom {}))

(defn- delivered [value]
  (let [ch (async/promise-chan)]
    (async/put! ch value)
    ch))

(defn- canonical-path ^String [path]
  (.getCanonicalPath (io/file path)))

(defn- generations-dir ^File [base]
  (io/file base "generations"))

(defn- generation-dir ^File [base generation-id]
  (io/file (generations-dir base) (str generation-id)))

(defn- workspace-dir ^File [base generation-id]
  (io/file base (str ".preparing-" generation-id)))

(defn- uuid! [value label]
  (try
    (UUID/fromString (str value))
    (catch IllegalArgumentException _
      (throw (ex-info (str "Invalid " label " generation id: " (pr-str value))
                      {:type :konserve-lmdb.datahike/invalid-generation-id
                       :generation-id value})))))

(defn- delete-tree! [^File root]
  (when (.exists root)
    (doseq [^File child (or (.listFiles root) (make-array File 0))]
      (if (.isDirectory child)
        (delete-tree! child)
        (when-not (.delete child)
          (throw (ex-info "Could not delete immutable-generation file."
                          {:type :konserve-lmdb.datahike/generation-delete-failed
                           :path (.getPath child)})))))
    (when-not (.delete root)
      (throw (ex-info "Could not delete immutable-generation directory."
                      {:type :konserve-lmdb.datahike/generation-delete-failed
                       :path (.getPath root)})))))

(defn- acquire-guard! [base]
  ;; Konserve owns the one canonical per-store fencing registry used by
  ;; Datahike's primary store and every Konserve-backed secondary. The canonical
  ;; generation base is this external store's stable identity.
  (gc-guard/writing! (canonical-path base)))

(defn- release-guard! [base token]
  (gc-guard/done! (canonical-path base) token)
  true)

(defn- generation-key-map [base generation-id attrs index-paths]
  {:type index-type
   :format-version generation-format-version
   :storage-owner :external
   :generation-strategy :full-lmdb-compact-copy
   :path (canonical-path base)
   :generation-id (str generation-id)
   :attrs attrs
   :index-paths index-paths})

(defn- generation-meta [generation-id parent-id attrs index-paths]
  {:format-version generation-format-version
   :generation-id (str generation-id)
   :parent-generation-id (some-> parent-id str)
   :attrs attrs
   :index-paths index-paths})

(defn- generation-store-key [base generation-id]
  (.getCanonicalPath (generation-dir base generation-id)))

(defn- open-generation-store [base generation-id]
  ;; LMDB explicitly forbids opening one environment path twice in a process:
  ;; its POSIX locks can undermine each other. Restores and historical DB values
  ;; may pin the same immutable generation concurrently, so share one read-only
  ;; mmap and count its owners rather than relying on the OS to tolerate it.
  (let [path (generation-store-key base generation-id)]
    (locking open-generation-stores
      (if-let [{:keys [store]} (get @open-generation-stores path)]
        (do (swap! open-generation-stores update-in [path :refs] inc)
            store)
        (let [store (s/connect-store path :navigable? true :flags n/MDB_RDONLY)]
          (swap! open-generation-stores assoc path {:store store :refs 1})
          store)))))

(defn- release-generation-store! [base generation-id store]
  (let [path (generation-store-key base generation-id)]
    (locking open-generation-stores
      (let [{registered :store refs :refs} (get @open-generation-stores path)]
        (when-not (identical? store registered)
          (throw (ex-info "Generation mmap owner does not match the registered LMDB environment."
                          {:type :konserve-lmdb.datahike/generation-store-mismatch
                           :path path})))
        (if (> (long refs) 1)
          (swap! open-generation-stores update-in [path :refs] dec)
          (do
            ;; Keep the entry until release succeeds, so a failure remains
            ;; retryable and another open cannot race a second environment in.
            (s/release-store store)
            (swap! open-generation-stores dissoc path)))))
    true))

(defn- delete-generation! [base generation-id]
  (let [path (generation-store-key base generation-id)]
    (locking open-generation-stores
      (when (contains? @open-generation-stores path)
        (throw (ex-info "Refusing to delete an immutable generation with an open mmap."
                        {:type :konserve-lmdb.datahike/generation-open
                         :generation-id (str generation-id)})))
      (delete-tree! (generation-dir base generation-id)))))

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

(declare ->DocIndex ->TransientDocIndex index-doc! unindex-doc! columnar-aggregate
         eid->hash project-hash build-generation! verify-generation!)

(defrecord PendingGeneration [base generation-id guard-token status])

(defn- close-store! [store closed base generation-id]
  (when store
    (locking closed
      (when-not @closed
        (if generation-id
          (release-generation-store! base generation-id store)
          (s/release-store store))
        (reset! closed true))))
  true)

(defn- retain-generation-index [index]
  ;; A no-op primary transaction still creates a new immutable Datahike DB
  ;; value. Give that value its own logical mmap owner: a preparation may be
  ;; aborted or ambiguous without closing the predecessor DB's query handle.
  (->DocIndex (open-generation-store (:base index) (:generation-id index))
              (:base index) (:generation-id index) (:attrs index)
              (:index-paths index) nil (atom false)))

(defn- abort-pending! [^PendingGeneration pending]
  (when pending
    (locking pending
      (when (= :prepared @(:status pending))
        (delete-generation! (:base pending) (:generation-id pending))
        (release-guard! (:base pending) (:guard-token pending))
        (reset! (:status pending) :aborted))))
  true)

(defn- release-pending! [^PendingGeneration pending outcome]
  (when pending
    (locking pending
      (let [outcome-status (:status outcome)]
        (when-not (contains? #{:committed :aborted :unknown} outcome-status)
          (throw (ex-info "Invalid prepared-generation release outcome."
                          {:type :konserve-lmdb.datahike/invalid-release-outcome
                           :outcome outcome})))
        (when (= :prepared @(:status pending))
          (when (= :aborted outcome-status)
            (delete-generation! (:base pending) (:generation-id pending)))
          ;; :unknown must retain the immutable generation. Authoritative GC roots
          ;; decide its fate after the ambiguous primary write is reconciled.
          (release-guard! (:base pending) (:guard-token pending))
          (reset! (:status pending) outcome-status)))))
  true)

(declare ->DocPreparation)

(defrecord DocIndex [store base generation-id attrs index-paths pending closed]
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

  (-transact [_ _]
    (throw (ex-info "Immutable document generations require batch-mode transactions."
                    {:type :konserve-lmdb.datahike/non-transient-mutation})))

  sec/ITransientSecondaryIndex
  (-as-transient [this]
    (->TransientDocIndex this (atom {}) (atom :open)))
  (-transact! [_ _]
    (throw (ex-info "A persistent document generation cannot be mutated in place."
                    {:type :konserve-lmdb.datahike/non-transient-mutation})))
  (-persistent! [this] this)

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

  sec/IDurableSecondaryIndex
  (-sec-generation-key-map [_]
    (when generation-id
      (generation-key-map base generation-id attrs index-paths)))
  (-sec-prepare [this _context]
    ;; A newly declared index enters the commit as an empty skeleton because it
    ;; did not exist when db-transient converted the transaction's old indices.
    ;; Seal an empty private generation here; its key-map is published only by
    ;; the same primary head write as the schema declaration.
    (let [prepared-index (cond
                           ;; A touched candidate transfers its private pending
                           ;; generation to preparation; it is not yet shared.
                           (and pending (= :prepared @(:status pending))) this
                           ;; An already-rooted predecessor needs a separate
                           ;; lease because abort/unknown closes prepared state.
                           generation-id (retain-generation-index this)
                           :else (build-generation! this {}))]
      (delivered (->DocPreparation prepared-index (atom false)))))
  (-sec-restore [_ _store key-map]
    (verify-generation! key-map)
    (let [configured-base (canonical-path base)
          rooted-base (:path key-map)]
      (when-not (= configured-base (canonical-path rooted-base))
        (throw (ex-info "Document generation belongs to a different configured path."
                        {:type :konserve-lmdb.datahike/generation-path-mismatch
                         :configured configured-base :rooted rooted-base})))
      (when-not (and (= attrs (:attrs key-map))
                     (= index-paths (:index-paths key-map)))
        (throw (ex-info "Rooted generation query configuration differs from the declared index."
                        {:type :konserve-lmdb.datahike/generation-config-mismatch
                         :configured {:attrs attrs :index-paths index-paths}
                         :rooted (select-keys key-map [:attrs :index-paths])})))
      (->DocIndex (open-generation-store rooted-base (:generation-id key-map))
                  configured-base (:generation-id key-map) attrs index-paths nil (atom false))))

  Closeable
  (close [_]
    ;; An uncommitted candidate is private. Close its mmap before deletion so
    ;; abort is portable to platforms that do not permit unlinking open files.
    (close-store! store closed base generation-id)
    (abort-pending! pending)))

(defrecord DocPreparation [index released]
  sec/IPreparedSecondaryGeneration
  (-sec-generation-index [_] index)
  (-sec-release [_ outcome]
    (locking released
      (when-not @released
        (when (contains? #{:aborted :unknown} (:status outcome))
          (close-store! (:store index) (:closed index)
                        (:base index) (:generation-id index)))
        (release-pending! (:pending index) outcome)
        (reset! released true)))
    (delivered true)))

(defrecord TransientDocIndex [source deltas state]
  sec/ISecondaryIndex
  (-search [_ query-spec entity-filter] (sec/-search source query-spec entity-filter))
  (-estimate [_ query-spec] (sec/-estimate source query-spec))
  (-can-order? [_ attr direction] (sec/-can-order? source attr direction))
  (-slice-ordered [_ query-spec entity-filter attr direction limit]
    (sec/-slice-ordered source query-spec entity-filter attr direction limit))
  (-indexed-attrs [_] (:attrs source))
  (-transact [_ _]
    (throw (ex-info "Use -transact! on a transient document index."
                    {:type :konserve-lmdb.datahike/invalid-transient-operation})))

  sec/ITransientSecondaryIndex
  (-as-transient [this] this)
  (-transact! [_ {:keys [^Datom datom added?]}]
    (when-not (= :open @state)
      (throw (ex-info "Document generation builder is no longer open."
                      {:type :konserve-lmdb.datahike/closed-builder})))
    (when (contains? (:attrs source) (.-a datom))
      (let [value (when added? (.-v datom))]
        (when (and added? (not (bytes? value)))
          (throw (ex-info "Document secondary values must be boring-encoded byte arrays."
                          {:type :konserve-lmdb.datahike/invalid-document-value
                           :value-type (some-> value class str)})))
        (swap! deltas assoc (.-e datom) value)))
    nil)
  (-persistent! [_]
    (when-not (compare-and-set! state :open :persisting)
      (throw (ex-info "Document generation builder was already frozen or aborted."
                      {:type :konserve-lmdb.datahike/closed-builder})))
    (try
      (let [result (if (and (:generation-id source) (empty? @deltas))
                     source
                     (build-generation! source @deltas))]
        (reset! state :persistent)
        result)
      (catch Throwable failure
        (reset! state :aborted)
        (throw failure))))

  sec/IDurableSecondaryTransient
  (-durable-persistent-result? [_] true)

  sec/IAbortableSecondaryTransient
  (-abort-transient! [_]
    (compare-and-set! state :open :aborted)
    true))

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

(defn- validate-generation-meta! [store key-map]
  (let [actual (k/get store generation-meta-key nil {:sync? true})
        expected {:format-version generation-format-version
                  :generation-id (str (:generation-id key-map))
                  :attrs (:attrs key-map)
                  :index-paths (:index-paths key-map)}]
    (when-not (and (map? actual)
                   (= expected (select-keys actual (keys expected))))
      (throw (ex-info "LMDB document generation metadata does not match its rooted key-map."
                      {:type :konserve-lmdb.datahike/generation-metadata-mismatch
                       :expected expected :actual actual})))
    actual))

(defn- validate-generation-key-map [key-map]
  (sec/validate-generation-key-map key-map)
  (when-not (= index-type (:type key-map))
    (throw (ex-info "Key-map is not a konserve-lmdb document generation."
                    {:type :konserve-lmdb.datahike/wrong-generation-type
                     :key-map key-map})))
  (when-not (string? (:path key-map))
    (throw (ex-info "Document generation key-map requires a canonical :path."
                    {:type :konserve-lmdb.datahike/invalid-generation-key-map
                     :key-map key-map})))
  (uuid! (:generation-id key-map) "rooted")
  (when-not (= generation-format-version (:format-version key-map))
    (throw (ex-info "Unsupported document-generation format."
                    {:type :konserve-lmdb.datahike/unsupported-generation-format
                     :format-version (:format-version key-map)})))
  key-map)

(defn verify-generation!
  "Verify that `key-map` names one existing immutable document generation.
  Opens it read-only and checks its embedded identity and query configuration."
  [key-map]
  (validate-generation-key-map key-map)
  (let [dir (generation-dir (:path key-map) (:generation-id key-map))]
    (when-not (.isDirectory dir)
      (throw (ex-info "Rooted document generation is absent."
                      {:type :konserve-lmdb.datahike/generation-absent
                       :path (.getPath dir)})))
    (let [store (open-generation-store (:path key-map) (:generation-id key-map))]
      (try
        (validate-generation-meta! store key-map)
        true
        (finally
          (release-generation-store! (:path key-map) (:generation-id key-map) store))))))

(defn- force-directory! [^File directory]
  (with-open [channel (FileChannel/open (.toPath directory)
                                        (into-array StandardOpenOption
                                                    [StandardOpenOption/READ]))]
    (.force channel true)))

(def ^:dynamic ^:no-doc *force-generation-directory!*
  "Fault-injection seam for immutable-generation durability tests."
  force-directory!)

(defn- distinct-directories [directories]
  (vals (into (array-map)
              (map (fn [^File directory]
                     [(canonical-path directory) directory]))
              directories)))

(defn- move-workspace! [^File workspace ^File generation]
  (.mkdirs (.getParentFile generation))
  ;; LMDB synced its data files; force the environment directory so their
  ;; directory entries are durable too. Then persist creation of the destination
  ;; parent before moving the environment into it. The source parent is the
  ;; generation base today.
  (*force-generation-directory!* workspace)
  (*force-generation-directory!* (.getParentFile workspace))
  (try
    (Files/move (.toPath workspace) (.toPath generation)
                (into-array StandardCopyOption [StandardCopyOption/ATOMIC_MOVE]))
    (catch AtomicMoveNotSupportedException failure
      (throw (ex-info "The generation filesystem does not provide atomic rename."
                      {:type :konserve-lmdb.datahike/atomic-generation-move-unsupported
                       :workspace (.getPath workspace)
                       :generation (.getPath generation)}
                      failure))))
  ;; LMDB made the copied environment durable before returning. An atomic
  ;; cross-directory rename changes BOTH parent directories. Force both before
  ;; a primary root may publish this id; deduplicate if a future layout places
  ;; workspace and generation under the same parent.
  (doseq [directory (distinct-directories [(.getParentFile generation)
                                           (.getParentFile workspace)])]
    (*force-generation-directory!* directory)))

(defn- build-generation! [^DocIndex source deltas]
  (let [base (canonical-path (:base source))
        generation-id (random-uuid)
        workspace (workspace-dir base generation-id)
        generation (generation-dir base generation-id)
        guard-acquired? (atom false)
        writer (atom nil)
        reader (atom nil)]
    (try
      (.mkdirs (io/file base))
      (reset! guard-acquired? (acquire-guard! base))
      (.mkdirs workspace)
      (if-let [source-store (:store source)]
        (s/compact! source-store (.getPath workspace))
        ;; connect-store initializes a new empty navigable LMDB generation.
        (let [empty-store (s/connect-store (.getPath workspace) :navigable? true)]
          (s/release-store empty-store)))
      (let [store (s/connect-store (.getPath workspace) :navigable? true)
            mutable (->DocIndex store base generation-id (:attrs source)
                                (:index-paths source) nil (atom false))]
        (reset! writer store)
        (doseq [[eid bytes] deltas]
          (when-let [old-h (k/get store [:e eid] nil {:sync? true})]
            (unindex-doc! mutable eid old-h))
          (when bytes
            (index-doc! mutable eid bytes)))
        (k/assoc store generation-meta-key
                 (generation-meta generation-id (:generation-id source)
                                  (:attrs source) (:index-paths source))
                 {:sync? true})
        (s/release-store store)
        (reset! writer nil))
      (move-workspace! workspace generation)
      (let [key-map (generation-key-map base generation-id (:attrs source) (:index-paths source))
            store (open-generation-store base generation-id)]
        (reset! reader store)
        (validate-generation-meta! store key-map)
        (let [result (->DocIndex store base generation-id (:attrs source)
                                 (:index-paths source)
                                 (->PendingGeneration base generation-id @guard-acquired?
                                                      (atom :prepared))
                                 (atom false))]
          (reset! reader nil)
          result))
      (catch Throwable failure
        (when-let [store @writer]
          (try (s/release-store store) (catch Throwable _)))
        (when-let [store @reader]
          (try (release-generation-store! base generation-id store) (catch Throwable _)))
        (try (delete-tree! workspace) (catch Throwable _))
        (try (delete-generation! base generation-id) (catch Throwable _))
        (when @guard-acquired?
          (try (release-guard! base @guard-acquired?) (catch Throwable _)))
        (throw failure)))))

;; ---------------------------------------------------------------------------
;; Registration

(defn- ->skeleton [config _db]
  (let [attrs (set (:attrs config))
        base (or (:path config)
                 (throw (ex-info "konserve-lmdb.datahike: :db.secondary/config must supply :path"
                                 {:type :konserve-lmdb.datahike/missing-path
                                  :config config})))
        index-paths (vec (:index-paths config))]
    (when (:fork config)
      (throw (ex-info "The old mutable :fork/:branch storage model is not compatible with immutable Datahike roots."
                      {:type :konserve-lmdb.datahike/unsupported-fork-config
                       :config config})))
    (when-not (= 1 (count attrs))
      (throw (ex-info "The document adapter currently requires exactly one cardinality-one attribute."
                      {:type :konserve-lmdb.datahike/invalid-attrs
                       :attrs attrs})))
    (->DocIndex nil (canonical-path base) nil attrs index-paths nil (atom false))))

(sec/register-index-type!
 index-type
 {:create ->skeleton
  :storage-owner :external
  :validate-generation validate-generation-key-map
  ;; Generations live in their own LMDB environments, never in Datahike's
  ;; primary Konserve store.
  :mark-generation (fn [_key-map _store] #{})
  :external-root
  (fn [key-map]
    {:secondary-type index-type
     :external-store-id (:path key-map)
     :generation-id (uuid! (:generation-id key-map) "rooted")})})

(defn- list-files! [^File dir]
  (if-not (.exists dir)
    []
    (do
      (when-not (.isDirectory dir)
        (throw (ex-info "Expected a directory while traversing immutable generations."
                        {:type :konserve-lmdb.datahike/gc-traversal-failed
                         :path (.getPath dir)})))
      (if-let [entries (.listFiles dir)]
        (seq entries)
        (throw (ex-info "Could not enumerate immutable generations; refusing GC."
                        {:type :konserve-lmdb.datahike/gc-traversal-failed
                         :path (.getPath dir)}))))))

(defn- sweep-generations-unsafe!
  "Delete external generations not named by `generation-ids`.

  UNSAFE INTERNAL MECHANISM. The caller must already hold a cross-process
  coordinator snapshot proving that the supplied ids are the complete
  authoritative Datahike root set. The current Datahike adapter cannot produce
  that proof, so production code must not call this function."
  [base generation-ids]
  (let [base (canonical-path base)
        roots (set (map #(str (uuid! % "GC root")) generation-ids))
        dir (generations-dir base)
        children (list-files! dir)]
    (when-not (seq roots)
      (throw (ex-info "External generation GC requires a complete non-empty authoritative root set."
                      {:type :konserve-lmdb.datahike/gc-roots-required})))
    (when (gc-guard/in-flight? base)
      (throw (ex-info "External generation GC is fenced by an in-flight preparation."
                      {:type :konserve-lmdb.datahike/gc-in-flight})))
    (doseq [^File child children]
      (when-not (and (.isDirectory child)
                     (try (UUID/fromString (.getName child)) true
                          (catch IllegalArgumentException _ false)))
        (throw (ex-info "Unexpected entry in immutable-generation directory; refusing GC."
                        {:type :konserve-lmdb.datahike/gc-traversal-failed
                         :path (.getPath child)}))))
    ;; Verify every root before the first deletion.
    (doseq [generation-id roots]
      (let [path (generation-dir base generation-id)]
        (when-not (.isDirectory path)
          (throw (ex-info "Authoritative GC root is absent."
                          {:type :konserve-lmdb.datahike/gc-root-absent
                           :generation-id generation-id})))
        (let [store (open-generation-store base generation-id)]
          (try
            (let [meta (k/get store generation-meta-key nil {:sync? true})]
              (when-not (and (= generation-format-version (:format-version meta))
                             (= generation-id (:generation-id meta)))
                (throw (ex-info "Authoritative GC root has invalid embedded identity."
                                {:type :konserve-lmdb.datahike/gc-root-invalid
                                 :generation-id generation-id :metadata meta}))))
            (finally (release-generation-store! base generation-id store))))))
    (let [existing (set (map #(.getName ^File %) children))
          deleted (set/difference existing roots)]
      (locking open-generation-stores
        (let [open-unrooted (set (filter #(contains? @open-generation-stores
                                                     (generation-store-key base %))
                                         deleted))]
          (when (seq open-unrooted)
            (throw (ex-info "External generation GC refuses to unlink an open unrooted mmap."
                            {:type :konserve-lmdb.datahike/gc-generation-open
                             :generation-ids open-unrooted})))
          (doseq [generation-id deleted]
            (delete-tree! (generation-dir base generation-id)))))
      {:retained roots :deleted deleted})))

(defn gc-generations!
  "External generation collection is deliberately disabled.

  A caller-supplied set is not proof that it contains every Datahike branch,
  durable pin, historical root, or ambiguous commit. Konserve's in-process
  `gc-guard` fences writers but cannot make such a set authoritative across
  processes. This entry point therefore always fails closed until Datahike can
  supply a coordinator-issued authoritative-root snapshot token."
  [_base _generation-ids]
  (throw (ex-info
          "External generation GC requires an authoritative Datahike root-snapshot coordinator; collection is disabled."
          {:type :konserve-lmdb.datahike/gc-coordinator-required})))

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
