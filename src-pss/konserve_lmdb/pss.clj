(ns konserve-lmdb.pss
  "Teach this store's boring codec the persistent-sorted-set node/root types, so
  a datahike or yggdrasil PSS-over-konserve backend serialises its index nodes
  THROUGH konserve-lmdb (boring) instead of konserve's fressian serializer.

  OPTIONAL. Not on the core classpath -- lives under `src-pss`, pulled in only by
  a build that already has `org.replikativ/persistent-sorted-set` >= 0.5.140 (the
  first release carrying `org.replikativ.persistent-sorted-set.cbor`).

  ## Why a registry at connect, not `assoc-serializers`

  konserve-lmdb does not go through konserve's `PStoreSerializer`; it bakes a
  boring `:registry` into ONE shared, cached reader (`nav-ctx`) reused across
  every scan/project/nav row. So handlers cannot be attached to a live store the
  konserve way -- they must ride in the store-config `:registry` at connect. The
  storage a PSS root resolves to does not exist until after open, so
  `resolve-storage` reads a write-once CELL you `reset!` once the store is up --
  the same shape `datahike.cbor` uses.

      (def cell (atom nil))
      (def cfg  {:backend :lmdb :path p :id id
                 :registry (pss/boring-registry (fn [_] @cell))})
      (def store (ks/connect-store cfg opts))        ; or via a durable G-Set
      (reset! cell (make-storage store))             ; IStorage over `store`"
  (:require [boring.core :as boring]
            [org.replikativ.persistent-sorted-set.cbor :as pss-cbor]))

(defn boring-registry
  "A boring tag-registry carrying the PSS Leaf/Branch/root handlers, to pass as
  `:registry` in an lmdb store-config.

  `resolve-storage` is pss-cbor's root resolver: `(fn [root-meta] IStorage)` --
  usually `(fn [_] @cell)` over a write-once storage cell. Options:
    :default-bf   backstop branching factor for pre-self-describing blobs (32)
    :resolve-cmp  `(fn [root-meta] comparator)` (defaults to `compare`)
    :registry     an existing registry to extend (defaults to a fresh empty one),
                  so datahike's element/DB handlers can be folded in on top."
  ([resolve-storage] (boring-registry resolve-storage {}))
  ([resolve-storage {:keys [default-bf resolve-cmp registry]
                     :or   {default-bf 32 resolve-cmp (fn [_] compare)}}]
   (pss-cbor/install (or registry (boring/tag-registry))
                     {:default-bf      default-bf
                      :resolve-storage resolve-storage
                      :resolve-cmp     resolve-cmp})))
