(ns konserve-lmdb.migrate
  "Migrate a format v1 store to v2. THE ONLY MIGRATION THERE IS.

   v1 is what shipped. v2 is everything this branch added at once --
   order-preserving keys, the format marker, versioned mode, and the
   length-prefixed value layout -- so there is one step to run and no chain.

   v1 keys are `tag | length | content`, so byte order is (type, length,
   content) -- deterministic, but not the key's order. v2 keys are
   order-preserving, which is what makes range and prefix scans mean anything.
   v1 values are a `{:meta .. :value ..}` map, where reaching the value walks
   past the whole metadata map; v2 puts the metadata's length in front, so both
   are constant-time. See `store/split-tag`.

   ## Why this copies rather than migrating in place

   Not caution -- necessity. An in-place migration would leave old-encoded and
   new-encoded keys in one database at the same time, and THEY CANNOT BE TOLD
   APART: both are just bytes, and every v2 tag is also a valid v1 tag. There is
   no discriminator to resume from and no way to know which half of a crashed
   migration you are looking at. So the source is opened read-only and never
   written."
  (:require [konserve-lmdb.native :as n]
            [konserve-lmdb.buffer :as buf]
            [konserve-lmdb.keys :as kk]
            [konserve-lmdb.store :as s]
            [boring.core :as boring]
            [replikativ.logging :as log])
  (:import [java.io File]))

(set! *warn-on-reflection* true)

(defn- v1-store? [env]
  (nil? (n/lmdb-get env s/format-marker-key)))

(defn- convert-value
  "Re-encode a stored blob into the TARGET's format.

   A v1 store can already hold a mix: this backend wrote boring values before
   it changed its keys, and byte-0 dispatch let both coexist. So the value side
   is per blob here too.

   THE TARGET'S FORMAT, NOT MERELY \"boring\". This used to pass a boring blob
   through untouched, which silently disagreed with the marker in two ways: a
   store migrated as navigable still held stringref blobs, which cannot be
   navigated, so `project` refused per key with a message about an encoding the
   caller never chose; and the entries stayed in the envelope layout, where
   reaching the value walks past the whole metadata map on every read. Rewriting
   is the one chance to fix both, and a migration is already rewriting
   everything.

   A blob with no konserve wrapper -- one the Direct API wrote -- is passed
   through unchanged. It has no metadata to relayout, and refusing it would
   make a store that works today unmigratable."
  ^bytes [^bytes vb type-handlers registry navigable?]
  (let [store-like {:registry registry :type-handlers type-handlers
                    :navigable? navigable?}
        ;; `s/decode-entry` rather than a dispatch of our own. This carried a
        ;; two-case copy -- legacy or boring -- which is a thing that goes stale
        ;; silently the moment the store learns a third case, and it also read
        ;; boring blobs without the store's own options.
        data (s/decode-entry store-like vb)]
    (if (and (map? data) (contains? data :meta))
      (s/encode-entry store-like (:meta data) (:value data))
      vb)))

(defn migrate-store!
  "Copy the v1 store at `from-path` to a new store at `to-path`.

   Options:
     :type-handlers -- buffer handler registry, for custom types in v1 blobs
     :registry      -- boring registry, for writing those types back out
     :batch-size    -- entries per write transaction (default 10 000)
     :versioned?    -- create the target as a versioned store (default false)
     :navigable?    -- create the target as navigable (default true, as for a
                       new store). Migration is the one chance to change this
                       without rewriting every blob a second time.
     :progress-fn   -- called with the running entry count after each batch

   Returns `{:entries n :verified true}`. Leaves the source untouched: swap and
   delete it yourself once satisfied.

   CUSTOM TYPES NEED BOTH REGISTRIES -- the buffer handlers to read and a boring
   registry to write. That is the one place a caller cannot avoid supplying two,
   and a decode failure aborts loudly rather than silently writing an
   UnknownRecord in place of the real value."
  [from-path to-path & {:keys [type-handlers registry batch-size progress-fn
                               versioned? navigable?]
                        :or {batch-size 10000 navigable? true}}]
  (when (.exists (File. ^String to-path))
    (throw (ex-info (str "Target " to-path " already exists. Migration writes a "
                         "NEW store; point it at a fresh path.")
                    {:type :konserve-lmdb/migration-error :path to-path})))
  ;; MDB_RDONLY, so the docstring's claim that the source is never written is
  ;; enforced by LMDB rather than by convention. A read-only env also does not
  ;; take the writer lock, so a migration can run against a store another
  ;; process is still writing.
  (let [src (n/open-env from-path :flags n/MDB_RDONLY)]
    (try
      (when-not (v1-store? src)
        (throw (ex-info (str "Store at " from-path " is not format v1 -- it "
                             "already carries a format marker. Nothing to "
                             "migrate.")
                        {:type :konserve-lmdb/migration-error :path from-path})))
      (.mkdirs (File. ^String to-path))
      (let [dst (n/open-env to-path {})]
        (try
          ;; The marker goes in FIRST, so an interrupted run leaves an obviously
          ;; incomplete v2 store rather than an ambiguous one.
          ;; EVERY FLAG detect-format! READS MUST BE WRITTEN HERE. It takes
          ;; them from the marker and nowhere else, so an omitted one is not a
          ;; default -- it is nil, and `(boolean nil)` is false.
          ;;
          ;; :versioned? was omitted once and every migrated store reopened
          ;; unversioned regardless of intent. :navigable? had the same defect:
          ;; a migrated store opened UNNAVIGABLE, so `project` and `fold`
          ;; refused on it with a message about stringref that had nothing to
          ;; do with what actually went wrong.
          (n/lmdb-put dst s/format-marker-key
                      (boring/encode {:format-version s/current-format-version
                                      :versioned? (boolean versioned?)
                                      :navigable? (boolean navigable?)}))
          ;; STREAMED, one chunk at a time. `lmdb-keys` would materialise every
          ;; key in the store into a single vector -- and again for the
          ;; verification pass -- while also allocating from the env's arena,
          ;; which is never freed. A migration is exactly the operation you run
          ;; against your biggest store, so it must be bounded in memory by the
          ;; chunk, not by the store.
          (let [total
                (loop [start nil total 0]
                  (let [batch (n/scan-chunk src {:start start :limit batch-size :values? true})]
                    (if (empty? batch)
                      total
                      (let [pairs (mapv (fn [[^bytes kb ^bytes vb]]
                                          [(kk/store-key (buf/decode kb))
                                           (convert-value vb type-handlers registry navigable?)])
                                        batch)
                            total' (+ total (count pairs))]
                        (n/lmdb-multi-put dst pairs)
                        (when progress-fn (progress-fn total'))
                        (if (< (count batch) batch-size)
                          total'
                          (recur (n/key-successor (first (peek batch))) total'))))))
                ;; Verify every source key resolves in the target under its new
                ;; encoding -- also streamed, keys only. Cheap next to the copy,
                ;; and the failure it catches (a key that re-encoded to something
                ;; unfindable) is otherwise silent.
                missing
                (loop [start nil missing (long 0)]
                  (let [batch (n/scan-chunk src {:start start :limit batch-size :values? false})]
                    (if (empty? batch)
                      missing
                      (let [gone (reduce (fn [acc [^bytes kb _]]
                                           (if (n/lmdb-get dst (kk/store-key (buf/decode kb)))
                                             acc (inc acc)))
                                         (long missing) batch)]
                        (if (< (count batch) batch-size)
                          gone
                          (recur (n/key-successor (first (peek batch))) (long gone)))))))]
            (when (pos? missing)
              (throw (ex-info (str missing " of " total " keys are not readable "
                                   "in the migrated store. The target is "
                                   "incomplete; delete it.")
                              {:type :konserve-lmdb/migration-error
                               :missing missing :entries total})))
            (log/info (str "konserve-lmdb: migrated " total " entries from "
                           from-path " to " to-path))
            {:entries total :verified true})
          (finally (n/close-env dst))))
      (finally (n/close-env src)))))
