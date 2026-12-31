(ns konserve-lmdb.store
  "Direct LMDB store implementing konserve protocols.

   Bypasses DefaultStore and Fressian - uses buffer encoder directly.

   Storage format:
   - key (UTF-8 bytes) → {:meta {...} :value ...} (buffer encoded)"
  (:refer-clojure :exclude [get])
  (:require [konserve.protocols :as p :refer [PLockFreeStore PAssocSerializers]]
            [konserve.impl.defaults :as kd]
            [konserve.utils :refer [async+sync *default-sync-translation*]]
            [konserve.store :as store]
            [konserve-lmdb.native :as n]
            [konserve-lmdb.buffer :as buf]
            [konserve-lmdb.keys :as kk]
            [konserve-lmdb.versioned :as v]
            [replikativ.logging :as log]
            [boring.core :as boring]
            [boring.nav :as nav]
            [boring.mmap :as bmm]
            [superv.async :refer [go-try-]])
  (:import [java.io File]
           [java.nio.file Files LinkOption]
           [java.lang.foreign MemorySegment]
           [java.nio.charset StandardCharsets]
           [org.replikativ.boring BufferSource ByteSource Reader]
           [org.replikativ.boring.ffm SegmentSource]))

(set! *warn-on-reflection* true)

;;; Key encoding
;;;
;;; Dispatched on the store's format, because it is not migratable per blob the
;;; way values are. A value's format is discoverable from its first byte, but
;;; you cannot dispatch on a key you have not found yet, and a v1 key and a v2
;;; key are both just bytes -- so a store is entirely one or the other, decided
;;; once at connect from the format marker.

(defn- encode-key
  "Encode a store key to bytes."
  ^bytes [key-format key]
  (if (identical? :v1 key-format)
    (buf/encode key)
    (kk/store-key key)))

(defn- decode-key
  "Decode bytes back to a store key."
  [key-format ^bytes key-bytes]
  (if (identical? :v1 key-format)
    (buf/decode key-bytes)
    (kk/store-key->user-key key-bytes)))

;;; Format marker

(def ^:const reserved-tag
  "First byte of every key this store reserves for itself.

   0xFF exceeds every type tag (all >= 0x21) and every store key opens with the
   tuple tag 0x2A, so nothing a user key can encode to lands in this space. A
   whole prefix rather than a single key, so later internals -- a sequence
   counter, a pin table -- get somewhere to live without another format bump."
  0xFF)

(def reserved-lower-bound
  "Exclusive upper bound for user data: the bare 0xFF byte.

   Sorts BELOW every reserved key, since a prefix sorts below what extends it.
   An unbounded scan ends here, which excludes the whole reserved space at zero
   per-entry cost."
  (byte-array [(unchecked-byte reserved-tag)]))

(def format-marker-key  (byte-array [(unchecked-byte reserved-tag) (unchecked-byte 0x00)]))
(def sequence-key       (byte-array [(unchecked-byte reserved-tag) (unchecked-byte 0x01)]))

(def ^:const current-format-version
  "The store format a NEW store is created with.

  THERE ARE ONLY TWO LAYOUTS, not three. v1 is what shipped: buffer-encoded
  keys and a `{:meta .. :value ..}` map, and it is the only format any released
  version of this library ever wrote. Everything else -- order-preserving keys,
  the format marker, versioned mode, and the value layout in `split-tag` --
  arrived together on the unmerged branch that becomes v2. So there is exactly
  ONE migration to run, v1 to v2, and no chain.

  The value layout changed once WITHIN v2, during that branch, from the
  `{:meta .. :value ..}` map to the length-prefixed form. That needed no version
  bump because no v2 store existed outside development, and because the two
  value layouts are decidable from byte 0 anyway -- a store carrying both reads
  correctly and converts each entry as ordinary writes touch it. Bumping to 3
  would have advertised compatibility with a format that has no users."
  2)

;; There is deliberately no `reserved-key?` predicate. Every caller that used to
;; need one -- `-keys`, and every unbounded range -- bounds its scan at
;; `reserved-lower-bound` instead, which excludes the same keys without touching
;; them. A predicate invites filtering AFTER the rows have been read, which is
;; what `-keys` used to do over a vector of every key in the store.

(defn- ->u64 ^bytes [^long v]
  (.array (.putLong (java.nio.ByteBuffer/allocate 8) v)))

(defn- u64-> ^long [^bytes bs]
  (.getLong (java.nio.ByteBuffer/wrap bs)))

(def ^:const hlc-logical-bits
  "Low bits of the HLC coordinate reserved for the logical counter; the high
   48 bits are wall-clock milliseconds. 16 bits = 65536 writes per millisecond
   before the logical carries into the next millisecond."
  16)

(defn next-sequence!
  "Allocate the next version coordinate -- a 64-bit HYBRID LOGICAL CLOCK (HLC)
   -- inside the caller's write transaction.

   The coordinate becomes part of a versioned key, so it must be strictly
   monotonic, unique, and order-preserving. A bare wall clock is none of those:
   two writes in the same millisecond collide on the IDENTICAL key (the second
   overwrites the first), and a stepped/NTP-skewed clock can place a later write
   at an earlier position, which `-get` then never returns. An HLC fixes both --
   high 48 bits are wall-clock millis, low 16 are a logical counter:

     hlc = if now-ms is beyond `last`  then (now-ms << 16)     ; fresh millisecond
           else                             (last + 1)         ; same/earlier ms:
                                                               ; bump the logical,
                                                               ; carrying into the
                                                               ; ms bits on overflow
                                                               ; -- monotonic even
                                                               ; when the clock
                                                               ; repeats or steps back.

   So it keeps every guarantee the old counter gave (monotonic, unique, no
   overwrite) and ALSO carries wall-clock meaning in its high bits, which is what
   makes time-based `since`/`as-of`/retention possible.

   Atomic because LMDB has exactly one writer and this read-modify-write runs
   inside that writer's transaction. Seamless over a pre-HLC (counter) store: an
   HLC is astronomically larger than any counter value, so the first HLC write
   sorts after every existing version -- monotonicity holds, no migration."
  ^long [txn]
  (let [prev (if-let [bs (n/get-in-txn txn sequence-key)] (u64-> bs) 0)
        now  (bit-shift-left (System/currentTimeMillis) hlc-logical-bits)
        nxt  (if (pos? (Long/compareUnsigned now prev)) now (unchecked-inc prev))]
    (n/put-in-txn txn sequence-key (->u64 nxt))
    nxt))

(defn- decide-format
  "Decide a store's key format through `txn`, writing the marker for a store
   that has none and no data yet. See `detect-format!`.

   Absent marker plus existing data means a v1 store: WARN, KEEP WORKING, DO NOT
   REFUSE. Refusing on upgrade breaks a running system for something that is not
   a correctness problem, and a store that worked yesterday should still work
   after a version bump. `:format` forces the decision either way.

   Returns `{:key-format :v1|:v2 :versioned? bool}`."
  [txn path requested versioned? navigable? read-only?]
  (let [marker (some-> (n/get-in-txn txn format-marker-key) boring/decode)
        detected (cond
                   marker                 (:format-version marker)
                   (n/empty-in-txn? txn)  :new
                   :else                  1)]
    (when (and (= requested :v2) (= detected 1))
      (throw (ex-info (str "Store at " path " uses format v1, but :format :v2 was "
                           "requested. Migrate it, or drop the :format option to "
                           "open it as v1.")
                      {:type :store-configuration-error :backend "konserve-lmdb"
                       :path path})))
    (when (and read-only? (= detected :new))
      (throw (ex-info (str "Store at " path " has not been initialised, and it was "
                           "opened read-only (MDB_RDONLY), so it cannot be. Open it "
                           "writable once first.")
                      {:type :store-configuration-error :backend "konserve-lmdb"
                       :path path})))
    (cond
      (= detected :new)
      ;; NAVIGABLE BY DEFAULT for a new store. Stringref buys ~17% on
      ;; repeated-string data and costs a little on data without it, and in
      ;; exchange it makes a blob unnavigable -- so projection, the thing this
      ;; store is fastest at, is unavailable. Paying the space by default and
      ;; letting a size-critical deployment opt out is the better trade.
      (let [nav? (if (some? navigable?) (boolean navigable?) true)]
        (n/put-in-txn txn format-marker-key
                      (boring/encode {:format-version current-format-version
                                      :versioned? (boolean versioned?)
                                      :navigable? nav?}))
        {:key-format :v2 :versioned? (boolean versioned?) :navigable? nav?})

      (= detected 1)
      (do (when-not (= requested :v1)
            (log/warn (str "konserve-lmdb: store at " path " uses format v1. "
                           "Keys are not order-preserving, so range and prefix "
                           "scans are unavailable. Migrate with "
                           "(konserve-lmdb.migrate/migrate-store! \"" path "\" "
                           "\"<new-path>\" opts). v1 support will be removed in "
                           "a future release.")))
          {:key-format :v1 :versioned? false :navigable? false})

      (= detected current-format-version)
      (do (when (and (some? versioned?)
                     (not= (boolean versioned?) (boolean (:versioned? marker))))
            (throw (ex-info (str "Store at " path " was created with :versioned? "
                                 (boolean (:versioned? marker)) " and cannot be "
                                 "reopened as " (boolean versioned?) ". Versioned "
                                 "and unversioned entries share a key layout, so "
                                 "the modes interoperate -- but flipping silently "
                                 "would change what -dissoc means, so it must be "
                                 "explicit.")
                            {:type :store-configuration-error
                             :backend "konserve-lmdb" :path path})))
          ;; An EXISTING store keeps whatever it was created with, so flipping
          ;; the default cannot change the encoding of a store already in use.
          ;; Unlike :versioned?, this may be overridden freely: the formats
          ;; interoperate on read -- boring decodes both -- so the only
          ;; consequence is that blobs written before the switch stay
          ;; unnavigable, which `project` reports per key.
          {:key-format :v2
           :versioned? (boolean (:versioned? marker))
           :navigable? (if (some? navigable?)
                         (boolean navigable?)
                         (boolean (:navigable? marker)))})

      :else
      (throw (ex-info (str "Store at " path " declares format version " detected
                           ", which this version of konserve-lmdb does not "
                           "understand. Upgrade konserve-lmdb.")
                      {:type :store-configuration-error :backend "konserve-lmdb"
                       :path path :format-version detected})))))

(defn- detect-format!
  "Decide a store's key format at connect. See `decide-format`.

   ONE WRITE TRANSACTION for a writable environment: the marker read, the
   emptiness check and the marker write. In separate transactions two processes
   opening a NEW directory at once could disagree -- the slower one found no
   marker, then a non-empty database (the faster one's marker), took the store
   for v1 and encoded its keys differently. Each could then create-only the
   same logical key under a different physical one, both successfully, which
   defeats the fence at the very first write. A read-only environment cannot
   initialise anything, so it only reads, and refuses an uninitialised one."
  [env path requested versioned? navigable? read-only?]
  (if read-only?
    (n/with-read-txn [txn env]
      (decide-format txn path requested versioned? navigable? true))
    (n/with-write-txn [txn env]
      (decide-format txn path requested versioned? navigable? false))))

;;; Helper for registry-aware encode/decode

(def ^:const legacy-map-tag
  "`buffer/TAG_MAP`. Every value the pre-boring format wrote is a
  `{:meta ... :value ...}` map, so a legacy blob ALWAYS starts with this byte.

  That is what makes the format discriminable without a header. CBOR encodes a
  map as 0xa0-0xbb, or opens with 0xd9 0x01 0x00 under stringref, and 0x0c is
  CBOR for the integer 12 -- which a WRAPPED konserve value never is, because
  it is always a map.

  Note the qualifier. That invariant covers the legacy and envelope layouts,
  both of which wrap; it says nothing about a bare value, and
  `(k/assoc store :k 12)` under a bare layout would write exactly this byte.
  `split-tag` below does not rest on any such invariant.

  `legacy-blobs-start-with-the-map-tag` pins this one, since v1 and v2 still
  rest on it."
  0x0C)

(def ^:const split-tag
  "First byte of a SPLIT blob, which is `<0x1C><meta-len:u32><meta><value>`.

  NOT A WELL-FORMED CBOR INITIAL BYTE, and that is the whole point. RFC 8949
  reserves additional information 28-30, so major type 0 with ai=28 -- 0x1C --
  cannot begin any valid CBOR item. No boring blob starts with it, no legacy
  blob starts with it (0x0C), and no bare value a user could store starts with
  it either, because a bare value is a CBOR item and this byte cannot open one.

  This is a discriminator grounded in the SPEC rather than in a konserve
  invariant, which is what `legacy-map-tag` is. That difference matters: the
  layout below no longer wraps values, so the `a konserve value is always a
  map` argument is gone, and a scheme that needed it could not be extended
  safely. Three formats now coexist and every one of them is decidable from
  byte 0 alone -- so a store may hold a mix indefinitely and no migration is
  required to READ one.

  `split-blobs-cannot-be-confused-with-a-value` pins it.

  ## Why the layout

  A `{:meta .. :value ..}` map is sequential, so one of the two must be walked
  past to reach the other: `:meta` was cheap only because it was written first,
  and every projection paid to skip it. Putting the metadata's length in front
  makes both constant-time from one key. Measured over 20k rows, one field:

    envelope   0.163 us/row read, 0.766 meta, 124 B
    split      0.091         ,    0.726     , 111 B
    bare value 0.086 (the floor -- no metadata stored at all)

  Reads reach the floor, metadata stays constant-time, and the blob is SMALLER:
  five header bytes cost less than a map head plus the two tag-27 keyword keys
  `:meta` and `:value`, which are about nine bytes each.

  The alternative considered was a second LMDB key holding the metadata. It
  reaches the same read speed and costs a second B-tree entry per value, a
  second put per write in a distant subtree, twice the keys, +5% on disk, and a
  rewrite of versioned GC, tombstones and all three delete paths. This costs
  five bytes.

  ## What a corrupted length does

  THE LENGTH HAS NO REDUNDANCY. Flip a byte in it and the value item is looked
  for at the wrong offset, where the reader finds whatever is there. The paths
  do not agree on the result, and that is inherent rather than a defect to fix:

    k/get      a plausible WRONG VALUE
    scan       succeeds, wrong value
    project    succeeds, wrong value
    fold       :boring/truncated-input

  Same bytes, two outcomes, because `fold` walks with probes that must match
  and the others decode whatever begins at the offset. Detecting this would
  mean a checksum, which is a real option but not a free one, and LMDB does not
  provide one underneath. Callers who need corruption DETECTION rather than
  corruption tolerance should be told to put it in the value."
  0x1C)

(def ^:const split-header-size
  "`split-tag` plus a four-byte big-endian metadata length.

  Fixed width rather than a varint: the value's offset is then a load and an
  add with no branch, on a path that runs per row. Four bytes caps metadata at
  4 GiB, which is not a limit anyone will meet -- konserve metadata is a key, a
  type and a timestamp."
  5)

(defn- boring-opts
  "Encode/decode options for this store.

  `:trust-index :trusted` NO LONGER SELECTS ANYTHING. boring removed per-node
  index validation entirely -- the index is a trust boundary there now, and
  there is one read path rather than two. The key is kept because boring keeps
  it: removing an option key silently no-ops rather than failing, so it is a
  documented no-op on both sides instead of a hole.

  What it USED to buy, recorded because the reasoning is why boring's default
  changed: validation cost a FULL CONTAINER WALK per node, which is exactly the
  work an index exists to avoid -- 47 us of a node's ~50 us, making an indexed
  lookup 6.7x SLOWER than an unindexed one on a source read once, which is
  every read here. Trusting it was right for this store specifically, because
  it owns every byte it writes and a blob arrives from its own mapping rather
  than from a user. boring then made that the only behaviour.

  The argument used to have a third clause -- that LMDB checksums its own
  pages. IT DOES NOT. No page checksums, no data checksums; it is a documented
  non-feature. Nothing depended on it, but a reason that is not true is worse
  than one fewer reason."
  [store]
  {:registry (or (:registry store) (boring/tag-registry))
   :trust-index :trusted})

(def ^:private default-index-min
  "DEPRECATED AS A PIN -- kept only to record why it was wrong, and no longer
  passed unless the caller sets `:index-min` explicitly.

  It pinned 16, which OVERRODE boring's default and, on the shapes this store
  holds, admitted no container at all. The evidence against it was already in
  this docstring: \"a threshold that admitted only the root produced one node,
  +0.18% bytes, and 17.9x\". That is the case a document store is, and 16 is
  not that threshold -- a five- or six-key root map is under it, so the root
  got no node either.

  The `:index-min 2 produced 639 nodes and was slower` measurement is still
  true and is why boring's default is 4 rather than 2: the floor is a CAPTURE
  gate, and everything reaching `keep-node?` captures anchors before being
  refused. boring decides this now; this store should not have a second
  opinion about it."
  nil)

(defn- encode-boring
  "boring bytes for `value`.

  Three encodings, and the choice is a real one:

  | option                  | wire        | navigable | size |
  |-------------------------|-------------|-----------|------|
  | (default)               | stringref   | NO        | 1.00 |
  | `:navigable? true`      | plain       | yes       | ~1.17 |
  | `:navigable?` + `:index`| plain+frame | yes, jumps| ~1.18 |

  A NAVIGABLE VALUE GIVES UP STRINGREF, AND THAT IS NOT MERELY A SIZE TRADE --
  it is what keeps `project` correct. boring 0.1.11 made the index frame carry
  a pointer table, so a stringref document sealed with an index IS navigable in
  general, and turning it on here looked free. It is not, because THIS STORE
  PUTS TWO DOCUMENTS IN ONE BUFFER: `<header><meta item><value item><frame>`.

  `boring.nav` decides whether a buffer opens a stringref namespace by reading
  BYTE 0, which here belongs to the metadata half. Give the value half an
  envelope and the source never learns about it: the pointer table is not in
  play, reference-encoded KEYS do not resolve, and `lookup-map` reports present
  keys as ABSENT. Measured -- `[:tail :region]` came back -1 on a key that was
  there.

  What hid it is that `walk-from` answers -2 for a tag, so `project` took its
  realise-the-value fallback and stayed CORRECT while allocating 757 kB per row
  against 2 kB, 10.5x the blob. Every test passed; only the allocation counter
  showed it. That is the whole reason `projection-profile` measures allocation
  beside time.

  Making this work needs boring to be able to open a source ROOTED AT AN
  OFFSET -- reading the envelope there and installing that sub-document's
  pointer table -- which it cannot do today and which `reader-root-offset`
  deliberately refuses to guess at, having been reverted twice for guessing.

  NAVIGABILITY IS THE EXPENSIVE BIT, NOT THE INDEX. The index frame on top adds
  only +0.9%
  more, and at 1.4 MB it is +0.1%. The +25% previously attributed to
  `indexing` was almost entirely the stringref loss.

  WHAT NAVIGABILITY COSTS IS SHAPE-DEPENDENT, over a wide range, and this used
  to quote a single +17.1% from one datom-shaped blob as though it generalised.
  It does not. The driver is how much STRING REPETITION one blob contains --
  each value is its own blob here, so a stringref table cannot amortise across
  entries the way it does in a batch. Measured:

    all-distinct strings, 200        -0.0%
    a small 3-field record           -7.3%   (stringref LOSES: the namespace
                                              wrapper costs more than it saves)
    a medium nested document        +19.9%
    a 32 KB DOM scrape              +23.9%
    a 256-datom node                +53.7%
    300 uniform event maps          +55.4%

  So for record-shaped data navigability is free or better, and for the nested,
  repetitive documents a document store actually accumulates it is a quarter to
  a half of the bytes. That is the real price of `project` and
  `project-reduce`, and it is worth knowing before choosing.

  What navigability buys is large: reading one field through `boring.nav`
  against a full decode measured 0.8 us against 19.7 us on an 8 KB blob, and
  129 us against 4.3 ms on a 1.4 MB one -- the gap widens with size, because
  decode materialises everything and navigation skips.

  The INDEX is a separate, smaller decision on top: it turns a linear walk
  within a container into a binary search, which only pays above roughly a
  thousand entries in that container. Below that it is overhead. See
  `boring-opts` for why it is viable here at all."
  (^bytes [store value] (encode-boring store value false))
  (^bytes [store value meta?]
   (let [opts (boring-opts store)]
     ;; STRINGREF SURVIVES NAVIGABILITY WHEN THERE IS AN INDEX, because the
     ;; value half is then read through a VIEW that begins at its own first
     ;; byte -- see `value-source` and `store-encode-entry`. Without an index
     ;; there is no frame to carry the pointer table, so a reference could not
     ;; be resolved from an offset and stringref must stay off.
     ;;
     ;; The METADATA half is never stringref'd: three keys, nothing to win, and
     ;; it is read whole at a fixed offset rather than navigated.
     (if (and (:navigable? store) (or meta? (not (:index store))))
       (boring/encode value (assoc opts :stringref false))
       (boring/encode value opts)))))

(defn- store-encode
  "Encode a value. Always boring; the legacy format is read-only now.

  boring is smaller and faster on this shape -- measured against the buffer
  format on a 256-datom node, 2.6x faster to decode at half the size -- and it
  is the encoding konserve's other backends speak, so a type handler written
  once (datahike.cbor, persistent-sorted-set.cbor) works here too. The buffer
  format needed its own handler for every type, which is why datahike-lmdb
  exists.

  There was briefly a `:legacy-encoding?` option to keep writing the buffer
  format. It shipped in no release and is gone: carrying a second write path
  means every future change has to be made twice, and the read path below
  already keeps existing stores working."
  ^bytes [store value]
  (encode-boring store value))

(defn- blob-bytes
  "A blob as an array, copying it out of the mapping if that is where it lives.

   The copy is what the `:row-fn` path exists to avoid, so this is only for the
   paths that genuinely need an array -- the legacy decoder and the full-decode
   fallback, both of which take one."
  ^bytes [blob]
  (if (bytes? blob)
    blob
    (let [^ByteSource s blob
          n (int (.size s))
          out (byte-array n)]
      (.copyTo s 0 out 0 n)
      out)))

(defn- blob-byte
  "Byte `i` of a blob, whether it is an array or a source over the mapping.
   -1 past the end, so a truncated blob classifies as no format at all rather
   than raising here."
  ^long [blob ^long i]
  (if (bytes? blob)
    (if (< i (alength ^bytes blob)) (bit-and (aget ^bytes blob i) 0xff) -1)
    (let [^ByteSource s blob]
      (if (< i (.size s)) (bit-and (.at s i) 0xff) -1))))

(defn- legacy?
  "Whether a blob is in the pre-boring format -- see `legacy-map-tag`."
  [blob]
  (= legacy-map-tag (blob-byte blob 0)))

(defn- split?
  "Whether a blob is in the length-prefixed SPLIT layout -- see `split-tag`."
  [blob]
  (= split-tag (blob-byte blob 0)))

(defn- value-offset
  "Where the value item starts in a split blob.

   THE POINT OF THE WHOLE LAYOUT: four byte loads and an add, with no
   dependence on the metadata's contents. In the v2 envelope the same question
   meant walking the entire metadata map, on every row of every scan."
  ^long [blob]
  (+ split-header-size
     (bit-or (bit-shift-left (blob-byte blob 1) 24)
             (bit-shift-left (blob-byte blob 2) 16)
             (bit-shift-left (blob-byte blob 3) 8)
             (blob-byte blob 4))))

(defn- unnavigable-value!
  [key cause]
  (throw (ex-info (str "Cannot navigate the value at key " (pr-str key)
                       ". It was most likely written before this store was "
                       "navigable; stringref blobs cannot be navigated. "
                       "Rewrite the key, or use scan, which decodes.")
                  {:type :konserve-lmdb/unnavigable-value :key key}
                  cause)))

(defn- value-source
  "A `ByteSource` view over the VALUE DOCUMENT of a split blob -- from the value
   item's first byte to the end, frame included.

   THE WHOLE POINT IS BYTE 0. `boring.nav` decides whether a buffer opens a
   stringref namespace by reading its first byte, and in a split blob that byte
   belongs to the METADATA half. Handing nav the blob and an offset therefore
   hides the value's envelope: the pointer table is never installed and
   reference-encoded KEYS resolve to nothing, so `lookup-map` answers ABSENT for
   keys that are present. Starting the view AT the value makes the sub-document
   a document, and every existing mechanism works with no change to boring.

   A DELEGATING VIEW, not a copy: `at`/`i16`/`i32`/`i64` add the offset and read
   straight through to the mapping. Measured at ~118 B per row against 2 120 B
   for building a fresh `nav/source`, which is why this is handed to
   `nav/re-point!` rather than used to make a source per row.

   `heapArray` MUST be nil. Its contract says the array may only be returned
   when it IS the source in its entirety -- the Reader assumes offset 0, so a
   partial view would alias the wrong bytes."
  ^ByteSource [blob ^long off]
  (let [^ByteSource base (if (bytes? blob)
                           (BufferSource. (java.nio.ByteBuffer/wrap ^bytes blob))
                           blob)
        n (- (.size base) off)]
    (reify ByteSource
      (size [_] n)
      (at [_ p] (.at base (+ p off)))
      (i16 [_ p] (.i16 base (+ p off)))
      (i32 [_ p] (.i32 base (+ p off)))
      (i64 [_ p] (.i64 base (+ p off)))
      (copyTo [_ p dst o len] (.copyTo base (+ p off) dst o len))
      (heapArray [_] nil))))

(defn- split-blob
  "`<0x1C><meta-len:u32><meta item><value item>` from two already-encoded items."
  ^bytes [^bytes mb ^bytes vb]
  (let [ml (alength mb)
        out (byte-array (+ split-header-size ml (alength vb)))]
    (aset-byte out 0 (unchecked-byte split-tag))
    (aset-byte out 1 (unchecked-byte (unsigned-bit-shift-right ml 24)))
    (aset-byte out 2 (unchecked-byte (unsigned-bit-shift-right ml 16)))
    (aset-byte out 3 (unchecked-byte (unsigned-bit-shift-right ml 8)))
    (aset-byte out 4 (unchecked-byte ml))
    (System/arraycopy mb 0 out split-header-size ml)
    (System/arraycopy vb 0 out (+ split-header-size ml) (alength vb))
    out))

(defn- store-encode-entry
  "Encode a konserve entry -- metadata and value -- in the split layout.

  Two `boring/encode` calls and a copy, where v2 made one call on a two-entry
  map. The extra call is not extra WORK: the map's own entries had to be
  encoded either way, and what is saved is the map head and the two tag-27
  keyword keys. The blob comes out smaller, 111 B against 124 B on a
  three-field record with standard konserve metadata."
  ^bytes [store meta value]
  (let [mb (encode-boring store meta true)
        vb (encode-boring store value)
        blob (split-blob mb vb)]
    (if-not (:index store)
      blob
      ;; ONE FRAME, OVER THE VALUE, ROOTED AT THE BLOB.
      ;;
      ;; Each half used to be encoded with `encode-indexed`, which appends a
      ;; frame whose offsets are relative to THAT HALF. `nav/source-at` reads
      ;; the last nine bytes of the WHOLE blob, so it took the value half's
      ;; back-pointer as blob-absolute, found no frame prefix there, and
      ;; silently proceeded with no index -- while the bytes were paid for.
      ;; Measured: `index seen from offset 0` false, the same half standalone
      ;; true.
      ;;
      ;; `build-index` now takes a base, so the index is expressed in the
      ;; blob's coordinates and sealed at the blob's end. `nav/source-at blob
      ;; (value-offset blob)` then finds it with no change to boring.nav.
      ;;
      ;; The metadata half is deliberately NOT indexed: it is three keys, and
      ;; `store-decode-meta` reads it as one whole item at a fixed offset
      ;; rather than navigating into it.
      ;; `:index-min` IS BORING'S TO DECIDE. This used to pass a pin of 16 --
      ;; see `default-index-min` -- which excluded the small top-level map that
      ;; every value here is, and that map's node is the one every projection
      ;; path uses. Only an explicit caller setting is forwarded now.
      (let [opts (cond-> (assoc (boring-opts store) :index (:index store))
                   (:index-min store) (assoc :index-min (:index-min store)))
            ;; BASE 0: the frame describes the VALUE DOCUMENT, not the blob.
            ;;
            ;; It used to be rooted at the blob (`base = vo`) so that
            ;; `nav/source` over the whole blob could find it. That forced the
            ;; value half to give up stringref: `boring.nav` decides whether a
            ;; buffer opens a stringref namespace by reading BYTE 0, which in a
            ;; split blob belongs to the METADATA half -- so an envelope on the
            ;; value half went unseen, the pointer table was never installed,
            ;; and reference-encoded KEYS resolved to nothing. `lookup-map`
            ;; reported present keys as absent.
            ;;
            ;; Reading through a view that starts at the value makes byte 0 the
            ;; value's own first byte, and every existing mechanism then works
            ;; unchanged. The frame has to be in the same coordinates as the
            ;; view, which is base 0.
            idx (boring/build-index vb opts 0)]
        (if (nil? idx)
          blob
          (let [bos (java.io.ByteArrayOutputStream.)]
            (.write bos blob)
            ;; `data-len` is where the frame BEGINS, which is the blob's end.
            ;; `data-len` is where the frame begins IN THE VIEW -- the end of
            ;; the value half, not of the blob. The bytes land in the same
            ;; place either way, since the value is last; only the trailing
            ;; back-pointer changes what it is relative to.
            (boring/seal-index! (boring/writer) bos idx (alength ^bytes vb) opts)
            (.toByteArray bos)))))))
(defn ^:no-doc encode-entry
  "`store-encode-entry`, for a caller with no connected store.

   `konserve-lmdb.migrate` writes entries into a target env directly, so it
   needs the encoder without the record around it. `store-like` is any map
   carrying `:registry`, `:navigable?` and `:index` -- the three things
   `encode-boring` reads."
  ^bytes [store-like meta value]
  (store-encode-entry store-like meta value))

(defn- store-decode
  "Decode a value, dispatching on the format it was written in.

  PER BLOB, not per store -- exactly konserve's own model. A store holds a mix
  indefinitely and switching the encoding needs no migration: values already
  written keep their format forever, and every read looks at the byte in front
  of it. Measured free: the check is one array load against a ~18 us decode.

  THREE LAYOUTS, all decidable from byte 0 -- legacy, envelope and split; see
  `split-tag`. A split blob is not a map on the wire at all, so it is
  reassembled into the `{:meta .. :value ..}` shape every caller here expects. Callers that want only one half
  should say so: `store-decode-meta` and `store-decode-value` each read one
  item and leave the other's bytes untouched, which is the entire reason the
  layout exists."
  [store ^bytes data-bytes]
  (cond
    (split? data-bytes)
    (let [opts (boring-opts store)
          vo (value-offset data-bytes)]
      {:meta (boring/decode-at data-bytes split-header-size opts)
       :value (boring/decode-at data-bytes vo opts)})

    (legacy? data-bytes)
    (if-let [registry (:type-handlers store)]
      (buf/decode-with-registry registry data-bytes)
      (buf/decode data-bytes))

    :else (boring/decode data-bytes (boring-opts store))))

(defn ^:no-doc decode-entry
  "`store-decode`, for a caller with no connected store.

   The counterpart of `encode-entry`, and the reason both are public: a
   migration reads entries out of one env and writes them into another without
   a store record around either, and it must not carry its own copy of the
   format dispatch. `konserve-lmdb.migrate` did carry one, and it went stale
   the moment the split layout arrived -- it met 0x1C and decoded it as raw
   CBOR.

   `store-like` is any map carrying `:registry` and `:type-handlers`."
  [store-like ^bytes blob]
  (store-decode store-like blob))

(defn- custom-handlers?
  "Whether this store has any user-registered legacy type handlers.

   Every store gets a registry at connect, so its mere presence says nothing --
   only whether anything was put in it."
  [store]
  (when-let [r (:type-handlers store)]
    (not (.isEmpty ^java.util.HashMap (:by-tag r)))))

(defn- nav-ctx
  "The store's shared navigation context, or nil if it cannot navigate.

   A context carries boring's encoded-key cache and its resolved reader
   configuration. Both are facts about the OPTIONS, not about any document, so
   one per store is the right granularity -- one per call would re-check the
   options and re-encode `:meta` on every read. `project` builds its own per
   scan for the same reason.

   nil on a stringref store, where navigation cannot work at all, and nil on a
   store built before this field existed, so every caller must treat a missing
   context as \"decode instead\"."
  [store]
  (when (:navigable? store)
    (force (:nav-ctx store))))

(defn- store-decode-meta
  "Just the `:meta` of a stored blob, in whichever format it was written.

  `blob` is an array OR a `ByteSource` over LMDB's mapping, so a scan can hand
  this the mapping itself rather than a copy of it. `ctx` is an optional
  `nav/context`; without one this decodes.

  NO LAYOUT READS THE VALUE. Legacy never did. A split blob does not, because
  the metadata is a whole item at a fixed offset. An envelope blob does not
  either, because `:meta` happens to be the FIRST KEY ON THE WIRE -- it is a
  two-entry array-map and boring preserves insertion order, so it opens
  `a2 d8 27 65 3a 6d 65 74 61` and navigation reaches `:meta` without skipping
  the value at all.

  That last one is luck, and the split layout stops relying on it. Measured over a whole
  store: 4.331 us/row through the pre-nav path against 1.734 at 193-byte
  records, and 69.0 against 9.5 at 32 KB, where the old path dragged every
  document past to read a timestamp.

  Falls back to a full decode when there is no context, when navigation raises,
  and when it finds no `:meta`. The middle case is a blob written before the
  store became navigable -- stringref blobs cannot be navigated, since a cursor
  holds an offset and cannot resolve a reference defined earlier in the stream.
  Stores mix formats freely on read, so that is a per-blob condition rather
  than a store-level one, and falling back is what keeps it invisible.

  MISSING THIS WAS A REAL BUG, not a slow path: it decoded boring blobs with
  the legacy decoder and returned garbage metadata, which surfaced as wrong
  keys and duplicated entries in the compliance suite rather than as an error."
  ([store blob] (store-decode-meta store blob nil))
  ([store blob ctx]
   (cond
     ;; Split: one item at a fixed offset. No navigation, no context, and
     ;; nothing about the value is touched -- not even its length.
     ;; `blob` DIRECTLY, not `blob-bytes`. `decode-at` takes a ByteSource, so
     ;; copying first threw away the entire point of the row-fn: measured over
     ;; 32 KB documents, 39.8 KB allocated per row through the copy against
     ;; 8.0 KB reading the mapping, and it scales with document size -- the one
     ;; axis this path was changed to be flat on.
     (split? blob)
     (boring/decode-at blob split-header-size (boring-opts store))

     ;; The legacy meta-only decoder reads through the GLOBAL decoder and has no
     ;; access to a store's `:type-handlers`, so a meta map holding a
     ;; custom-typed key would decode to the wrong thing. Registered handlers
     ;; are rare and a wrong key is worse than a slow one, so those stores take
     ;; the registry-aware full decode instead.
     (legacy? blob)
     (let [bs (blob-bytes blob)]
       (if (custom-handlers? store)
         (:meta (store-decode store bs))
         (buf/decode-meta-only-from-bytes bs)))

     :else
     (or (when ctx
           (try
             (when-let [cur (clojure.core/get (nav/root blob ctx) :meta)]
               (nav/value cur))
             (catch Exception _ nil)))
         ;; Only reached for an unnavigable blob or one with no `:meta` at all,
         ;; neither of which a store this backend wrote produces. Copying here
         ;; costs a blob, but reporting nil metadata for a key that has some
         ;; would be a silently wrong GC decision.
         (:meta (store-decode store (blob-bytes blob)))))))

(defn- store-decode-value
  "Just the value of a stored blob, in whichever format it was written.

  The mirror of `store-decode-meta`, and on a split blob it is the same trick
  in the other direction: one item at an offset the header states, with the metadata's
  bytes never read. On v2 and legacy there is no way to avoid decoding the
  whole map and taking `:value` from it, because the value's position depends
  on the metadata's size -- which is the entire reason the split layout exists.

  A blob with no konserve wrapper at all -- one the Direct API wrote -- has no
  value to take, and this reports `::no-wrapper` rather than nil so the caller
  can tell it apart from a stored nil."
  [store ^bytes data-bytes]
  (if (split? data-bytes)
    (boring/decode-at data-bytes (value-offset data-bytes) (boring-opts store))
    (let [data (store-decode store data-bytes)]
      (if (and (map? data) (contains? data :meta))
        (:value data)
        ::no-wrapper))))

(defn- make-buf-decode-fn
  "A ByteBuffer decode function for `get-decode-in-txn`.

  ZERO COPY for the boring path: LMDB hands out a buffer over its own mapping,
  `MemorySegment/ofBuffer` wraps it without copying, and boring reads a
  ByteSource directly. Copying to a byte[] first was measured 1.74x SLOWER
  under sustained load (200 000 reads of a 7 KB node) and allocated 2.3x more
  -- the copy looks cheaper in an isolated benchmark and is not, because the
  isolated benchmark hides the collection it causes.

  The Reader is per call rather than per store because a store is shared
  across threads and a Reader is not thread-safe."
  [store]
  (let [opts (boring-opts store)]
    (fn [^java.nio.ByteBuffer buf]
      (if (= legacy-map-tag (bit-and (.get buf (.position buf)) 0xff))
        (if-let [registry (:type-handlers store)]
          (buf/decode-from* registry buf)
          (buf/decode-from buf))
        ;; A ByteSource, so `split?` and `value-offset` classify it exactly as
        ;; they do a byte array. FORGETTING THE SPLIT LAYOUT HERE WAS A REAL
        ;; BUG, not a slow path: this is the read half of every
        ;; read-modify-write, so a split blob
        ;; reached `boring/decode` as raw CBOR and raised `reserved
        ;; additional-info 28` -- 0x1C read as an item rather than as a header.
        (let [src (bmm/segment-source (MemorySegment/ofBuffer buf))]
          (if (split? src)
            {:meta (boring/decode-at src split-header-size opts)
             :value (boring/decode-at src (value-offset src) opts)}
            (boring/decode src opts)))))))

;;; Reads that respect the store's mode

(defn- current-value-bytes
  "Value bytes for `key`, or nil.

   In versioned mode this is the newest version, and a tombstone reads as
   absence -- `delete!` appends rather than removes, so the entry is still
   there and only the read may not see it."
  ^bytes [store key]
  (if (:versioned? store)
    (when-let [[_ vb] (v/latest (:env store) key)]
      (when-not (v/tombstone? vb) vb))
    (n/lmdb-get (:env store) (encode-key (:key-format store) key))))

;;; Chunked scanning
;;;
;;; Ahead of the store record because `-keys` uses it: konserve's GC path is
;;; `k/keys` then `multi-dissoc`, and enumerating a store is a range scan like
;;; any other. The user-facing range API built on top of these lives further
;;; down, with the ordering guarantees it has to assert.

(def ^:private default-chunk-size 512)

(defn- scan-entries
  "Lazy [key-bytes value-bytes] over a range, in chunks.

   Each chunk is its own short read transaction -- see `n/scan-chunk`. The cost
   is that a scan is NOT a consistent snapshot: writes landing between chunks
   are visible. That is the deliberate trade, because the alternative pins
   LMDB's freelist for the scan's whole life and defeats collection."
  [env {:keys [start end reverse? chunk-size] :as opts}]
  (lazy-seq
   (let [batch (n/scan-chunk env (assoc opts :limit chunk-size))]
     (cond
       (empty? batch) nil
       (< (count batch) chunk-size) batch
       :else
       ;; Resume past the last entry seen. Forward that is last-key||0x00, the
       ;; smallest key strictly greater. Backward it is the last key itself as
       ;; the new EXCLUSIVE upper bound, since the scan wants keys below it.
       (let [last-key (first (peek batch))]
         (concat batch
                 (scan-entries env
                               (if reverse?
                                 (assoc opts :end last-key)
                                 (assoc opts :start (n/key-successor last-key))))))))))

(defn- dedupe-versions
  "Newest entry per key, tombstoned keys dropped.

   Correct across chunk boundaries because it runs over the FLATTENED entry
   seq, not per chunk: versions of a key are contiguous, so one partition-by
   groups them wherever the chunk edges fall."
  [entries]
  (->> entries
       (partition-by (fn [[kb _]]
                       (vec (kk/group-prefix (kk/store-key->user-key kb)))))
       (map last)
       (remove (fn [[_ vb]] (v/tombstone? vb)))))

;;; Key metadata, key pages and batch deletion

(defn- key-meta-reader
  "`(fn [key-bytes blob])` -> the blob's metadata, for `-keys` and `-key-page`.

   A DAMAGED ROW MUST NAME ITSELF. Every other read path wraps its decode and
   reports the key -- `-get-in`, `scan`, `project` all do -- and enumeration did
   not, so a single corrupt blob failed the WHOLE enumeration with a bare
   byte-offset message. That is konserve's GC path: the store becomes both
   un-enumerable and un-collectable, and nothing says which row to remove."
  [store]
  (let [ctx (nav-ctx store)
        key-format (:key-format store)]
    (fn [kb blob]
      (try (store-decode-meta store blob ctx)
           (catch Exception e
             (throw (ex-info
                     (str "Could not read the metadata at key "
                          (pr-str (decode-key key-format kb))
                          ". The blob is damaged or was not "
                          "written by this store; k/keys "
                          "cannot enumerate past it.")
                     {:type :konserve-lmdb/undecodable-value
                      :key (decode-key key-format kb)} e)))))))

(defn- rows->key-metadata
  "Transducer from `[key-bytes meta]` rows to the key metadata `k/keys` returns."
  [key-format]
  (comp (map (fn [[^bytes kb meta]]
               {:key (decode-key key-format kb)
                :type (or (:type meta) :edn)
                :last-write (:last-write meta)
                ;; `konserve.gc/sweep!` deletes the key only while it holds this.
                :revision (:revision meta)}))
        ;; Internal append-log entry keys are an implementation
        ;; detail of the append log, not store contents.
        (remove #(and (uuid? (:key %))
                      (= :append-log (:type %))))))

;; A key-page cursor is a raw store key -- the first one the next page may
;; return -- carried as a string. A string rather than the byte array itself
;; because it compares by value, which is what konserve's stalled-page check
;; uses, and because a caller can log or persist it to resume a scan.

(defn- bytes->cursor ^String [^bytes kb]
  (.encodeToString (java.util.Base64/getUrlEncoder) kb))

(defn- cursor->bytes
  "The start key a cursor names; nil for the nil cursor that starts a scan."
  [cursor]
  (cond
    (nil? cursor) nil
    (string? cursor)
    (try (.decode (java.util.Base64/getUrlDecoder) ^String cursor)
         (catch IllegalArgumentException e
           (throw (ex-info "Not a key-page cursor of this store."
                           {:type :konserve-lmdb/invalid-key-page-cursor :cursor cursor} e))))
    :else (throw (ex-info "Not a key-page cursor of this store."
                          {:type :konserve-lmdb/invalid-key-page-cursor :cursor cursor}))))

(def ^:private batch-delete-chunk
  "Keys per write transaction in `-batch-delete`. LMDB has one writer, so a
   bounded transaction keeps a large sweep from stalling every other write; the
   same figure as `v/gc!`'s default batch."
  1000)

;;; Store record

;; THE CONDITIONAL PATH READS PRESENCE FIRST AND DECODES SECOND. Presence is a
;; fact about the key that LMDB answers exactly; inferring it from a decoded value
;; is what let create-only overwrite Direct-API entries that decode to nil, have
;; no `:meta`, or are zero bytes long. And deciding on presence before decoding is
;; what turns an undecodable entry into the documented refusal rather than a codec
;; exception.

(defn- current-entry-in-txn
  "The bytes of `key`'s current entry as `txn` (read or write) sees them, or nil
   when the key is ABSENT. Read through `txn`, so a conditional write's read and
   put are one transaction -- no nested read transaction, which in versioned mode
   could also fail with MDB_READERS_FULL while holding the writer lock.

   Not decoded and not interpreted: a Direct-API value is present, whatever its
   bytes. Unversioned, a zero-length value is present (an EMPTY array). Versioned,
   the newest entry of the key's group decides, and a zero-length one there is a
   tombstone, i.e. absence -- so a zero-length Direct-API `put` on a versioned store
   reads as a delete, one reason mixing the two APIs there is unsupported."
  ^bytes [store txn key ^bytes key-bytes]
  (if (:versioned? store)
    (when-let [[_ vb] (v/latest-in-txn txn key)]
      (when-not (v/tombstone? vb) vb))
    (n/entry-in-txn txn key-bytes)))

(defn- current-entry
  "`current-entry-in-txn` in a read transaction of its own: ONE snapshot."
  ^bytes [store key]
  (n/with-read-txn [txn (:env store)]
    (current-entry-in-txn store txn key (encode-key (:key-format store) key))))

(defn- valid-revision?
  "Is `r` a revision this store will fence on? What konserve mints: a non-blank
   string (a per-JVM random UUID prefix plus a counter). Anything else that
   happens to be stored under `:revision` -- nil, `false`, a number -- is NOT a
   token, so it can neither be handed out nor matched. The ONE criterion for both
   `k/revision` and the comparison: a stored `false` used to be reported as
   unavailable by one and match a supplied `false` in the other."
  [r]
  (and (string? r) (not (.isBlank ^String r))))

(defn- entry-revision
  "The valid revision in the metadata of entry bytes `bs`, or nil when there is
   none -- a value written before revisions existed, a Direct-API value, bytes
   that do not decode at all, or a stored `:revision` that is not a token (see
   `valid-revision?`). nil is never a usable token; every caller refuses on it."
  [store ^bytes bs]
  (try
    (let [m (store-decode-meta store bs (nav-ctx store))
          r (when (map? m) (:revision m))]
      (when (valid-revision? r) r))
    (catch Exception _ nil)))

(defn- revision-unavailable [key]
  (ex-info (str "This key has no revision: it was written before konserve recorded "
                "them, or through the Direct API, so there is nothing to fence "
                "against. Delete it, or write it with konserve, to mint one.")
           {:type :konserve/revision-unavailable :key key}))

(defn- no-domain-reason
  "Why this store can make no conditional write, or nil when it can (`:machine`).

   MDB_NOLOCK: LMDB keeps no lock table, so it serialises no writers -- not across
   processes, and, since this store is lock-free, not across threads either.

   A legacy v1 store: its format is decided by the ABSENCE of a marker, and that
   decision is not durable. Once a v1 handle deletes the last key, another process
   finds an empty environment and initialises it as v2, so the two handles encode
   the same logical key to different bytes -- and a create-only write succeeds in
   each. Fencing therefore requires a marked (v2) store; migrate to get it."
  [store]
  (cond
    (:nolock? store) "it has no writer lock (MDB_NOLOCK)"
    (= :v1 (:key-format store)) (str "it is a legacy format-v1 store, whose format is not "
                                     "durable; migrate it to v2 (konserve-lmdb.migrate)")))

(defn- refuse-without-domain!
  "Refuse `:expected-revision` (when `write?`) and `:with-revision?` when this
   store has no conditional-write domain (see `no-domain-reason`). konserve core
   refuses both on writes and on `k/revision`; it does not on reads, and a
   revision handed out by a store that cannot honour it is a token no write here
   may accept. A READ ignores `:expected-revision`, which an options map shared
   with writes may carry."
  [store opts write?]
  (when-let [why (no-domain-reason store)]
    (when (and write? (contains? opts :expected-revision))
      (throw (ex-info (str "This store cannot honour :expected-revision: " why
                           ". The conditional write was refused.")
                      {:type :konserve/conditional-write-unsupported})))
    (when (:with-revision? opts)
      (throw (ex-info (str "This store has no revisions to report: " why
                           ". :with-revision? was refused.")
                      {:type :konserve/with-revision-unsupported})))))

(defn- check-expected-revision!
  "Reject the write or delete unless the stored revision is the one the caller
   expects.

   Called INSIDE the write transaction, which is what makes this a genuine
   compare-and-set rather than a check that a concurrent writer can slip past:
   LMDB serialises write transactions across every process using the environment,
   so the comparison and the put or delete are one step at `:machine` reach.

   `cur` is the key's current entry from `current-entry-in-txn`, nil when absent.
   Any `expected-revision` other than `konserve.core/absent` or the stored token
   is refused -- including `false`, which is not a request for an unconditional
   write. A key that exists but carries no readable revision is refused as
   `:konserve/revision-unavailable`."
  [store key expected-revision ^bytes cur]
  (cond
    (= kd/absent expected-revision)
    (when cur
      (throw (ex-info "Conditional write rejected: the key already exists."
                      {:type :konserve/revision-mismatch
                       :key key :expected expected-revision
                       :actual (entry-revision store cur)})))

    (nil? cur)
    (throw (ex-info "Conditional write rejected: the key does not exist."
                    {:type :konserve/revision-mismatch
                     :key key :expected expected-revision :actual kd/absent}))

    :else
    (let [actual (entry-revision store cur)]
      (cond
        (nil? actual)
        (throw (revision-unavailable key))

        (not= actual expected-revision)
        (throw (ex-info "Conditional write rejected: the stored revision is not the one this value was derived from."
                        {:type :konserve/revision-mismatch
                         :key key :expected expected-revision :actual actual}))))))

(defn- old-entry-in-txn
  "`[cur old-data]` for a write about to replace `key` inside `txn`: the current
   entry's bytes (nil unless needed) and its decoded `{:meta .. :value ..}`.

   Checks `:expected-revision` FIRST, before anything is decoded, when the caller
   passed one at all -- `contains?`, not truthiness, so no token value can turn a
   conditional write into an unconditional one. An unconditional unversioned
   write keeps the zero-copy decode it always had."
  [store txn key ^bytes key-bytes decode-fn opts]
  (refuse-without-domain! store opts true)
  (let [conditional? (contains? opts :expected-revision)]
    (if (or conditional? (:versioned? store))
      (let [cur (current-entry-in-txn store txn key key-bytes)]
        (when conditional?
          (check-expected-revision! store key (:expected-revision opts) cur))
        (some->> cur (store-decode store)))
      (n/get-decode-in-txn txn key-bytes decode-fn))))

(defrecord LMDBStore [env ^String path locks write-hooks type-handlers
                      registry index index-min navigable? key-format versioned?]
  ;; LMDB evaluates the comparison: `check-expected-revision!` runs INSIDE the
  ;; write transaction, and LMDB serialises those across every process using the
  ;; environment. konserve adds no mechanism of its own — no sidecar, no lock.
  ;; Declared rather than inferred from the domain, since a store can fence itself
  ;; without reaching across machines, which is exactly this case.
  p/PSelfConditionalWrite

  p/PConditionalWrite
  ;; `:machine`, not `:global` and not `:process`. The environment is opened with
  ;; MDB_NOTLS and WITHOUT MDB_NOLOCK, so LMDB's lock table is live and its single
  ;; writer is serialised across processes on this host — but a memory-mapped file
  ;; reaches no further than the host, and LMDB is explicitly unsafe on a network
  ;; filesystem.
  ;;
  ;; nil under MDB_NOLOCK and on a legacy v1 store -- see `no-domain-reason`.
  ;; Claiming a domain there would be the precise failure the protocol exists to
  ;; prevent; nil makes konserve refuse `:expected-revision` instead.
  (-conditional-write-domain [this] (when-not (no-domain-reason this) :machine))
  (-revision [this key opts]
    (async+sync (:sync? opts) *default-sync-translation*
                (go-try-
                 (refuse-without-domain! this {:with-revision? true} false)
                 ;; Presence first, from the key itself: a zero-length or
                 ;; undecodable Direct-API value is THERE, and answering `absent`
                 ;; for it would invite a create-only write over it.
                 (if-let [cur (current-entry this key)]
                   (or (entry-revision this cur)
                       (throw (revision-unavailable key)))
                   kd/absent))))

  p/PConditionalDelete
  ;; Where writes are fenced, `-dissoc` is too: the same check in the same kind of
  ;; transaction.
  (-supports-conditional-delete? [this] (nil? (no-domain-reason this)))

  p/PEDNKeyValueStore
  (-exists? [this key opts]
    (async+sync (:sync? opts) *default-sync-translation*
                (go-try-
                 (some? (current-value-bytes this key)))))

  (-get-meta [this key opts]
    (async+sync (:sync? opts) *default-sync-translation*
                (go-try-
                 (when-let [data-bytes (current-value-bytes this key)]
                   ;; Reads the FRONT of the blob, not all of it: `:meta` is the
                   ;; first key on the wire. On a 32 KB document this used to
                   ;; materialise the whole thing to answer with 68 bytes.
                   (store-decode-meta this data-bytes (nav-ctx this))))))

  (-get-in [this key-vec not-found opts]
    (async+sync (:sync? opts) *default-sync-translation*
                (go-try-
                 (refuse-without-domain! this opts false)
                 (let [key (first key-vec)
                       path (rest key-vec)
                       ;; A revision-bearing read decides presence as a conditional
                       ;; write does, so it never reports `absent` for a key holding
                       ;; a zero-length Direct-API value.
                       data-bytes (if (:with-revision? opts)
                                    (current-entry this key)
                                    (current-value-bytes this key))]
                   (if data-bytes
                     ;; Reads the value item only. In a split blob the metadata
                     ;; are never touched -- its length is in the header.
                     (let [value (cond
                                   (zero? (alength data-bytes)) ::no-wrapper
                                   ;; A revision-bearing read answers as `k/revision`
                                   ;; does for bytes that are not a konserve value.
                                   (:with-revision? opts)
                                   (try (store-decode-value this data-bytes)
                                        (catch Exception _ (throw (revision-unavailable key))))
                                   :else (store-decode-value this data-bytes))]
                       ;; A Direct-API blob can DECODE FINE and still be
                       ;; meaningless here, because arbitrary bytes are often
                       ;; valid CBOR. `store-decode-value` reports the absence
                       ;; of a konserve wrapper structurally rather than
                       ;; relying on the codec to fail, and distinguishes it
                       ;; from a stored nil.
                       (when (and (identical? ::no-wrapper value) (:with-revision? opts))
                         (throw (revision-unavailable key)))
                       (when (identical? ::no-wrapper value)
                         (throw (ex-info (str "Data was written with Direct API (store/put), "
                                              "not konserve API (k/assoc). Use store/get to "
                                              "read it, or re-write with k/assoc.")
                                         {:key key})))
                       (let [v (if (seq path)
                                 (get-in value path not-found)
                                 (if (nil? value) not-found value))]
                         (if (:with-revision? opts)
                           ;; One call for the value AND the token its successor
                           ;; will fence on. Two reads could straddle another
                           ;; writer's commit and pair a value with a revision that
                           ;; never belonged to it.
                           ;; So the revision comes from `data-bytes`, the copy the
                           ;; value was decoded from. Re-reading the key here was
                           ;; exactly that second read: under a concurrent writer it
                           ;; paired a value with a later write's revision, and a
                           ;; fenced write derived from that value then passed.
                           [v (entry-revision this data-bytes)]
                           v)))
                     (if (:with-revision? opts) [not-found kd/absent] not-found))))))

  (-assoc-in [this key-vec meta-up-fn val opts]
    ;; Uses write transaction for atomic read-modify-write
    ;; LMDB serializes write transactions, providing atomicity without locks
    (async+sync (:sync? opts) *default-sync-translation*
                (go-try-
                 (let [key (first key-vec)
                       path (rest key-vec)
                       key-bytes (encode-key key-format key)
                       decode-fn (make-buf-decode-fn this)]
                   (n/with-write-txn [txn env]
                     (let [old-data (old-entry-in-txn this txn key key-bytes decode-fn opts)
                           old-meta (:meta old-data)
                           old-value (:value old-data)
                           ;; meta-up-fn is (partial meta-update key :edn) which takes [old]
                           new-meta (if meta-up-fn (meta-up-fn old-meta) old-meta)
                           new-value (if (seq path)
                                       (assoc-in old-value path val)
                                       val)
                           blob (store-encode-entry this new-meta new-value)]
                       ;; A new version rather than an overwrite. The sequence
                       ;; is allocated INSIDE this write transaction, so it is
                       ;; unique under LMDB's single writer.
                       (n/put-in-txn txn
                                     (if versioned?
                                       (kk/versioned-key key (next-sequence! txn))
                                       key-bytes)
                                     blob)
                       ;; `:with-revision?` reports the revision this write PRODUCED,
                       ;; so a caller can chain a fenced write without a re-read. This
                       ;; store bypasses konserve's default backing, so the shape is
                       ;; its own to provide.
                       (if (:with-revision? opts)
                         [[old-value new-value] (:revision new-meta)]
                         [old-value new-value])))))))

  (-update-in [this key-vec meta-up-fn up-fn opts]
    ;; Uses write transaction for atomic read-modify-write
    ;; LMDB serializes write transactions, providing atomicity without locks
    (async+sync (:sync? opts) *default-sync-translation*
                (go-try-
                 (let [key (first key-vec)
                       path (rest key-vec)
                       key-bytes (encode-key key-format key)
                       decode-fn (make-buf-decode-fn this)]
                   (n/with-write-txn [txn env]
                     (let [old-data (old-entry-in-txn this txn key key-bytes decode-fn opts)
                           old-meta (:meta old-data)
                           old-value (:value old-data)
                           ;; The revision was checked in `old-entry-in-txn`, BEFORE
                           ;; `up-fn` runs: konserve promises that a rejected update
                           ;; does not call the caller's function at all.
                           target-val (if (seq path)
                                        (get-in old-value path)
                                        old-value)
                           new-target (if up-fn (up-fn target-val) target-val)
                           ;; meta-up-fn is (partial meta-update key :edn) which takes [old]
                           new-meta (if meta-up-fn (meta-up-fn old-meta) old-meta)
                           new-value (if (seq path)
                                       (assoc-in old-value path new-target)
                                       new-target)
                           blob (store-encode-entry this new-meta new-value)]
                       ;; A new version rather than an overwrite. The sequence
                       ;; is allocated INSIDE this write transaction, so it is
                       ;; unique under LMDB's single writer.
                       (n/put-in-txn txn
                                     (if versioned?
                                       (kk/versioned-key key (next-sequence! txn))
                                       key-bytes)
                                     blob)
                       (if (:with-revision? opts)
                         [[old-value new-value] (:revision new-meta)]
                         [old-value new-value])))))))

  (-dissoc [this key opts]
    (async+sync (:sync? opts) *default-sync-translation*
                (go-try-
                 (refuse-without-domain! this opts true)
                 (cond
                   ;; Compared and deleted in ONE write transaction. A versioned
                   ;; key that is already absent gets no tombstone.
                   (contains? opts :expected-revision)
                   (let [key-bytes (encode-key key-format key)]
                     (n/with-write-txn [txn env]
                       (let [cur (current-entry-in-txn this txn key key-bytes)]
                         (check-expected-revision! this key (:expected-revision opts) cur)
                         (when cur
                           (if versioned?
                             (v/delete! txn key (next-sequence! txn))
                             (n/del-in-txn txn key-bytes)))
                         (some? cur))))

                   versioned?
                   ;; A tombstone, not a removal: a pin taken before this must
                   ;; still see the value, so the entry is added rather than
                   ;; deleted. GC collects it once no live pin can reach it.
                   (n/with-write-txn [txn env]
                     (v/delete! txn key (next-sequence! txn))
                     true)

                   :else (n/lmdb-del env (encode-key key-format key))))))

  p/PMultiKeySupport
  (-supports-multi-key? [_] true)

  p/PMultiKeyEDNValueStore
  (-multi-get [this keys opts]
    (async+sync (:sync? opts) *default-sync-translation*
                (go-try-
                 (reduce (fn [acc key]
                           ;; `current-value-bytes`, NOT the mode-A key. In a
                           ;; versioned store an entry lives at
                           ;; `versioned-key(k, seq)` and the mode-A key never
                           ;; exists, so reading it directly returned NOTHING
                           ;; for every key `k/assoc` had written -- silently,
                           ;; as absence rather than as an error.
                           (if-let [data-bytes (current-value-bytes this key)]
                             (assoc acc key (store-decode-value this data-bytes))
                             acc))
                         {}
                         keys))))

  (-multi-assoc [this kvs meta-up-fn opts]
    (async+sync (:sync? opts) *default-sync-translation*
                (go-try-
                 ;; ONE WRITE TRANSACTION for the whole batch, which is what
                 ;; makes this multi-assoc rather than a loop of assocs -- and
                 ;; in versioned mode it is also where the sequences come from,
                 ;; since `next-sequence!` must be allocated under the single
                 ;; writer that is about to use it.
                 ;;
                 ;; This used to write the MODE-A key unconditionally. In a
                 ;; versioned store that entry sorts below every version -- it
                 ;; is version negative-infinity -- so the write left no
                 ;; version behind, was shadowed by any later `k/assoc`, and
                 ;; `k/get` only appeared to work because there was nothing
                 ;; newer to find.
                 ;; THE OLD-META READ HAPPENS INSIDE THE WRITE TRANSACTION.
                 ;;
                 ;; It ran before it, through `current-value-bytes` -> `n/lmdb-get`,
                 ;; which opens its own MDB_RDONLY transaction AND an
                 ;; `Arena/ofConfined` PER CALL. So a 1000-key batch opened a
                 ;; thousand read transactions in front of its single batched write:
                 ;; the put was batched and the reads never were. Measured at 7.0
                 ;; us/key of the 37.6 a konserve write cost, against 8.1 for the
                 ;; write itself.
                 ;;
                 ;; AND IT CLOSES A RACE, which is the better reason. Reading the
                 ;; metadata in one transaction and writing in another leaves a
                 ;; window for a second writer to commit in between, so `meta-up-fn`
                 ;; is applied to metadata that is already stale. Inside one write
                 ;; transaction the read and the write are atomic together, which is
                 ;; what a read-modify-write needs and what `with-write-txn`'s own
                 ;; docstring shows it being used for.
                 ;;
                 ;; VERSIONED MODE KEEPS THE OLD SHAPE. Its read is `v/latest`, a
                 ;; cursor walk that opens a READ transaction of its own, and nesting
                 ;; one inside a write transaction is a deadlock risk rather than a
                 ;; speedup.
                 (if versioned?
                   (let [blobs (mapv (fn [[key val]]
                                       (let [old-meta (when-let [bs (current-value-bytes this key)]
                                                        (store-decode-meta this bs (nav-ctx this)))
                                             new-meta (if meta-up-fn
                                                        (meta-up-fn key :edn old-meta)
                                                        old-meta)]
                                         [key (store-encode-entry this new-meta val)]))
                                     kvs)]
                     (n/with-write-txn [txn env]
                       (doseq [[key blob] blobs]
                         (n/put-in-txn txn (kk/versioned-key key (next-sequence! txn)) blob))))
                   ;; AN IMMUTABLE BATCH NEEDS NO OLD METADATA, so it needs no
                   ;; read. `:meta-all` is konserve's whole-batch annotation, so
                   ;; this is ONE check before the loop rather than a probe per
                   ;; key -- and it cannot be defeated by a dropped annotation
                   ;; the way a per-key map could, because it carries no keys to
                   ;; misread.
                   ;;
                   ;; SOUND BECAUSE THE ENTRY IS WRITE-ONCE. A content-addressed
                   ;; value either has no entry yet, so there is nothing to
                   ;; preserve, or holds the identical value, so merging would
                   ;; change nothing but `:last-write`.
                   ;;
                   ;; This is the only lever that REMOVES the read rather than
                   ;; relocating it: reading costs 7.0 us/key of the 37.6 a
                   ;; konserve write costs, against 8.1 for the write itself.
                   (let [immutable-batch? (:immutable? (:meta-all opts))]
                     (n/with-write-txn [txn env]
                       (doseq [[key val] kvs]
                         (let [kb (encode-key key-format key)
                               new-meta (if immutable-batch?
                                          (meta-up-fn key :edn nil)
                                          (let [old-meta (when-let [bs (n/get-in-txn txn kb)]
                                                           (store-decode-meta this bs (nav-ctx this)))]
                                            (if meta-up-fn
                                              (meta-up-fn key :edn old-meta)
                                              old-meta)))]
                           (n/put-in-txn txn kb (store-encode-entry this new-meta val)))))))
                 (into {} (map (fn [[k _]] [k true]) kvs)))))

  (-multi-dissoc [this keys opts]
    (async+sync (:sync? opts) *default-sync-translation*
                (go-try-
                 (if versioned?
                   ;; A VERSIONED DELETE IS AN APPEND. This used to call
                   ;; `lmdb-multi-del` on the mode-A key, which does not exist
                   ;; in a versioned store -- so the delete removed nothing,
                   ;; reported false, and the key stayed readable. Data the
                   ;; caller believed was gone. konserve's GC sweep is
                   ;; `k/keys` then `multi-dissoc`, so this was the whole of
                   ;; GC failing quietly on a versioned store.
                   ;; PRESENCE IS READ INSIDE THE TRANSACTION. Reading it
                   ;; first, through `current-value-bytes`, left a window in
                   ;; which another writer could commit a value that this
                   ;; call's tombstone then shadowed -- so the map said `false`
                   ;; for keys it had just destroyed. Measured under
                   ;; contention: 22 of 400. See `v/live-in-txn?`.
                   (n/with-write-txn [txn env]
                     (reduce (fn [acc key]
                               (let [live? (v/live-in-txn? txn key)]
                                 (v/delete! txn key (next-sequence! txn))
                                 (assoc acc key live?)))
                             {} keys))
                   (let [key-bytes-vec (mapv #(encode-key key-format %) keys)
                         results (n/lmdb-multi-del env key-bytes-vec)]
                     ;; Maps back BY BYTE-ARRAY IDENTITY: `results` is keyed by
                     ;; the very arrays passed in, and byte arrays have identity
                     ;; equality, so this lookup only works while `encode-key`
                     ;; returns a fresh array per call and those same arrays come
                     ;; back. Both encoders do today. An encoder that cached or
                     ;; copied would silently return false for every key here, so
                     ;; index positionally rather than trusting the round trip.
                     (into {} (map-indexed (fn [i key]
                                             [key (clojure.core/get results (nth key-bytes-vec i) false)])
                                           keys)))))))

  p/PKeyIterable
  (-keys [this opts]
    (async+sync (:sync? opts) *default-sync-translation*
                (go-try-
                 ;; ONE CHUNKED SCAN. This is konserve's GC path -- `gc/sweep!`
                 ;; is `k/keys` then `multi-dissoc` -- and it used to be three
                 ;; separate inefficiencies stacked: `lmdb-keys` materialised
                 ;; EVERY key in the store into one vector, then each key was
                 ;; fetched again by `lmdb-get` in its OWN read transaction
                 ;; (twice in versioned mode, once for the tombstone check and
                 ;; once for the metadata), then every blob was decoded whole to
                 ;; take `:meta` off the front.
                 ;;
                 ;; The scan replaces all three: keys and values arrive together
                 ;; from one cursor walk, in chunk-sized read transactions that
                 ;; do not pin the freelist, and the metadata comes out through
                 ;; `store-decode-meta`, which reads the front of the blob
                 ;; instead of all of it.
                 (let [read-meta (key-meta-reader this)
                       ;; Bounded rather than filtered: an unbounded scan stops
                       ;; BEFORE the reserved space, so the format marker and
                       ;; the sequence counter are excluded by the bound and not
                       ;; by a per-entry predicate over rows already read.
                       base {:start nil
                             :end reserved-lower-bound
                             :values? true
                             :chunk-size default-chunk-size}
                       rows (if versioned?
                              ;; A VERSIONED SCAN KEEPS THE COPYING PATH, for
                              ;; the same reason `make-range` does: a tombstone
                              ;; IS a zero-length value, and dedupe groups rows
                              ;; and inspects them AFTER the chunk has been
                              ;; read, which a row-fn -- running inside the
                              ;; transaction, before the group exists -- cannot
                              ;; serve. Dropping a tombstoned key here is what
                              ;; the second `lmdb-get` per key used to buy.
                              ;;
                              ;; Not "newest non-tombstone": that would skip
                              ;; back past the tombstone and report deleted
                              ;; keys, then stop once GC collapsed the group --
                              ;; making GC observably change `-keys` output.
                              (->> (scan-entries env base)
                                   dedupe-versions
                                   (map (fn [[kb vb]] [kb (read-meta kb vb)])))
                              ;; Unversioned: the metadata is read straight off
                              ;; LMDB's mapping and only the finished map
                              ;; escapes the transaction. Worth 18.1 -> 9.5
                              ;; us/row at 32 KB documents, where the copy is
                              ;; the whole document and the answer is 68 bytes.
                              (scan-entries
                               env (assoc base :row-fn read-meta)))]
                   (into [] (rows->key-metadata key-format) rows)))))

  p/PKeyPage
  (-supports-key-pages? [_] true)
  (-key-page [this cursor opts]
    ;; One page of what `-keys` returns, in the store's key order. The cursor is
    ;; the INCLUSIVE start of the next page -- a raw store key, so resuming is a
    ;; seek rather than a re-scan, whatever was written since. Each page is its
    ;; own short read transactions, as `-keys` is: pages are not a snapshot.
    (async+sync (:sync? opts) *default-sync-translation*
                (go-try-
                 (let [limit (long (:limit opts 1000))
                       _ (when-not (pos? limit)
                           (throw (ex-info "Page limit must be a positive integer."
                                           {:type :konserve/key-page-invalid-limit :limit limit})))
                       start (cursor->bytes cursor)
                       read-meta (key-meta-reader this)]
                   (if versioned?
                     ;; A PAGE ENDS ON A GROUP BOUNDARY. All versions of a key
                     ;; are read together and the next page starts past the
                     ;; whole group, at its upper bound. Ending a page on the
                     ;; last ROW instead would let a version appended between
                     ;; pages start the next page with a fragment of the same
                     ;; group -- the key listed twice, or a deleted key listed
                     ;; once from its older value.
                     ;;
                     ;; STREAMED, NOT GROUPED. Only the newest row of the group
                     ;; being read is held, and the row-fn answers inside the read
                     ;; transaction -- tombstone, or the metadata off the front of
                     ;; the blob -- so a key with a long, large history costs
                     ;; reading its rows, not holding them. Every version's
                     ;; metadata is read, not just the newest's, since which is
                     ;; newest is known only once the next row arrives; for a
                     ;; blob in a layout without metadata-only reads (see
                     ;; `store-decode-meta`) that read decodes the blob.
                     (let [emit (fn [out [_ _ kb x]]
                                  (case (nth x 0)
                                    ;; the newest version decides, as in `-keys`
                                    :tombstone out
                                    ;; thrown only for the newest version: `-keys`
                                    ;; never reads an older one either
                                    :error (throw (nth x 1))
                                    :meta (into out (rows->key-metadata key-format)
                                                [[kb (nth x 1)]])))
                           row-fn (fn [kb ^ByteSource src]
                                    (if (or (nil? src) (zero? (.size src)))
                                      [:tombstone]
                                      (try [:meta (read-meta kb src)]
                                           (catch Exception e [:error e]))))]
                       (loop [rows (scan-entries env {:start start
                                                      :end reserved-lower-bound
                                                      :values? true
                                                      :row-fn row-fn
                                                      :chunk-size (min default-chunk-size
                                                                       (max 16 (inc limit)))})
                              ;; [group-prefix user-key newest-key-bytes row-value]
                              cur nil
                              out []
                              groups 0]
                         (if-let [[kb x] (first rows)]
                           (let [uk (kk/store-key->user-key kb)
                                 prefix (kk/group-prefix uk)]
                             (cond
                               ;; a newer version of the group being read
                               (and cur (java.util.Arrays/equals ^bytes (nth cur 0) prefix))
                               (recur (rest rows) [prefix uk kb x] out groups)

                               ;; the next group starts and the page is full
                               (and cur (= (inc groups) limit))
                               {:keys (emit out cur)
                                :cursor (bytes->cursor (kk/group-upper-bound (nth cur 1)))}

                               :else
                               (recur (rest rows) [prefix uk kb x]
                                      (if cur (emit out cur) out)
                                      (if cur (inc groups) groups))))
                           ;; the scan ran out: this is the last page
                           {:keys (if cur (emit out cur) out) :cursor nil})))
                     ;; One read transaction of at most `limit` rows, the
                     ;; metadata read off the mapping as `-keys` does. A full
                     ;; page MAY be the last one; the next is then empty and
                     ;; ends the scan, which costs one seek.
                     (let [rows (n/scan-chunk env {:start start
                                                   :end reserved-lower-bound
                                                   :limit limit
                                                   :values? true
                                                   :row-fn read-meta})]
                       {:keys (into [] (rows->key-metadata key-format) rows)
                        :cursor (when (= (count rows) limit)
                                  (bytes->cursor (n/key-successor (first (peek rows)))))}))))))

  p/PBatchDelete
  (-supports-batch-delete? [_] true)
  (-batch-delete [_ keys opts]
    ;; Write transactions of at most `batch-delete-chunk` keys. Each one is
    ;; atomic -- stronger than the contract asks -- and chunking keeps a large
    ;; sweep from holding LMDB's single writer for its whole length. A chunk
    ;; that fails is aborted whole, so its keys are reported failed and nothing
    ;; else; the chunks around it still run.
    ;;
    ;; A missing key is deleted: removing nothing is the requested outcome.
    (async+sync (:sync? opts) *default-sync-translation*
                (go-try-
                 (let [;; Encoded up front, so a key this store cannot encode
                       ;; fails on its own instead of aborting a whole chunk.
                       encoded (mapv (fn [key]
                                       (try [key (if versioned? (kk/group-prefix key) (encode-key key-format key)) nil]
                                            (catch Exception e [key nil e])))
                                     ;; NOT deduplicated by `=`: -0.0 and 0.0 are
                                     ;; equal there but distinct keys here, and
                                     ;; dropping one would report it deleted while
                                     ;; it stays readable. A key given twice is
                                     ;; deleted twice, which is harmless.
                                     keys)
                       failed (into {} (keep (fn [[key _ e]] (when e [key e]))) encoded)
                       todo (remove #(nth % 2) encoded)]
                   (as-> (reduce (fn [acc chunk]
                                   (try
                                     (n/with-write-txn [txn env]
                                       (doseq [[key kb] chunk]
                                         (if versioned?
                                           ;; A VERSIONED DELETE IS A TOMBSTONE, as in
                                           ;; `-dissoc`: a pin taken before it must still
                                           ;; read the value, and `v/gc!` collects the
                                           ;; group once no pin can. A key that is
                                           ;; already absent -- never written, or
                                           ;; tombstoned -- gets none: it already reads
                                           ;; as absent, and every tombstone is an entry
                                           ;; GC must later collect. Read inside the
                                           ;; write transaction, so no writer can commit
                                           ;; between the check and the append.
                                           (when (v/live-in-txn? txn key)
                                             (v/delete! txn key (next-sequence! txn)))
                                           (n/del-in-txn txn kb))))
                                     (update acc :deleted into (map first) chunk)
                                     (catch Exception e
                                       (update acc :failed into (map (fn [[key]] [key e])) chunk))))
                                 {:deleted #{} :failed failed}
                                 (partition-all batch-delete-chunk todo)) result
                     ;; A key given twice, or two keys equal under `=`, can
                     ;; straddle a committed chunk and a failed one. Failed wins:
                     ;; a retry is idempotent, a false success is not.
                     (update result :deleted #(reduce disj % (clojure.core/keys (:failed result)))))))))

  p/PBinaryKeyValueStore
  (-bget [this key locked-cb opts]
    (async+sync (:sync? opts) *default-sync-translation*
                (go-try-
                 ;; `current-value-bytes`, so a versioned store reads its
                 ;; newest version. Reading the mode-A key directly meant every
                 ;; `bassoc` in a versioned store was unreadable by `bget` --
                 ;; `-bassoc` already wrote versioned keys, so the two halves
                 ;; of the binary API did not agree on where a value lives.
                 (when-let [data-bytes (current-value-bytes this key)]
                   (let [value (store-decode-value this data-bytes)]
                     (when (bytes? value)
                       (locked-cb {:input-stream (java.io.ByteArrayInputStream. ^bytes value)
                                   :size (alength ^bytes value)})))))))

  (-bassoc [this key meta-up-fn val opts]
    ;; Uses write transaction for atomic read-modify-write (for metadata)
    (async+sync (:sync? opts) *default-sync-translation*
                (go-try-
                 (let [key-bytes (encode-key key-format key)
                       ;; Convert various input types to byte array
                       ^bytes bytes-val (cond
                                          (bytes? val) val
                                          (string? val) (.getBytes ^String val StandardCharsets/UTF_8)
                                          (instance? java.io.InputStream val)
                                          (.readAllBytes ^java.io.InputStream val)
                                          (instance? java.io.File val)
                                          (java.nio.file.Files/readAllBytes (.toPath ^java.io.File val))
                                          :else (throw (ex-info "Unsupported binary type" {:type (type val)})))
                       decode-fn (make-buf-decode-fn this)]
                   (n/with-write-txn [txn env]
                     (let [old-data (if versioned?
                                      (some->> (current-entry-in-txn this txn key key-bytes)
                                               (store-decode this))
                                      (n/get-decode-in-txn txn key-bytes decode-fn))
                           old-meta (:meta old-data)
                           old-value (:value old-data)
                           ;; meta-up-fn is (partial meta-update key :binary) which takes [old]
                           new-meta (if meta-up-fn (meta-up-fn old-meta) old-meta)
                           blob (store-encode-entry this new-meta bytes-val)]
                       ;; A new version rather than an overwrite. The sequence
                       ;; is allocated INSIDE this write transaction, so it is
                       ;; unique under LMDB's single writer.
                       (n/put-in-txn txn
                                     (if versioned?
                                       (kk/versioned-key key (next-sequence! txn))
                                       key-bytes)
                                     blob)
                       [old-value bytes-val]))))))

  p/PWriteHookStore
  (-get-write-hooks [_] write-hooks)
  (-set-write-hooks! [this hooks-atom]
    (assoc this :write-hooks hooks-atom))

  p/PAssocSerializers
  (-assoc-serializers [this _serializers]
    ;; LMDB uses buffer type handlers, not fressian serializers.
    ;; Return this unchanged - serializers are ignored.
    this)

  p/PLockFreeStore
  (-lock-free? [_] true))

;;; Store creation

(def ^:const +default-map-size+
  "Default LMDB map size: 1GB"
  (* 1024 1024 1024))

(defn connect-store
  "Connect to an LMDB store implementing konserve protocols directly.

   This bypasses konserve's DefaultStore: values are encoded directly with
   boring (CBOR), the store's default format.

   LMDB provides native transaction support, so this store is always lock-free:
   - Read operations use MVCC (multiple concurrent readers)
   - Write operations use LMDB write transactions for atomicity
   - No application-level locks needed

   Arguments:
     path - Directory path for LMDB data files

   Options:
     :map-size - LMDB map size in bytes (default 1GB)
     :flags - LMDB environment flags (default 0). Common flags:
              n/MDB_RDONLY - Read-only mode, concurrent reading while another process writes
              n/MDB_NORDAHEAD - Don't use read-ahead, reduces memory pressure
              n/MDB_NOSYNC - Don't fsync after commit (faster but less durable)
              n/MDB_WRITEMAP - Use writeable mmap (faster but less crash-safe)
              n/MDB_NOTLS - Disable thread-local storage for multi-threaded apps
     :registry - a boring tag-registry for custom types. Governs how values are
                 encoded and decoded; build one with boring.core/register-tag
                 (see konserve-lmdb.pss/boring-registry for a worked example).
     :type-handlers - LEGACY. A konserve-lmdb.buffer registry, consulted only to
                      DECODE old v1 (buffer-encoded) blobs that carried custom
                      types. New writes never use it; leave unset unless reading
                      a pre-boring store.

   Example:
     (def store (connect-store \"/tmp/my-store\"))
     (k/assoc store :foo {:bar 42} {:sync? true})
     (k/get store :foo nil {:sync? true})

     ;; With a custom type registered in boring:
     (def registry (-> (boring/tag-registry)
                       (boring/register-tag 40001 java.net.URI str #(java.net.URI. %))))
     (def store (connect-store \"/tmp/my-store\" :registry registry))

     ;; With NORDAHEAD flag for large datasets:
     (def store (connect-store \"/tmp/big-store\" :flags n/MDB_NORDAHEAD))"
  [path & {:keys [map-size flags type-handlers registry index index-min
                  navigable? format versioned?] :as params
           :or {map-size +default-map-size+
                flags 0}}]
  ;; REFUSED, not ignored. This store bypasses DefaultStore entirely and uses
  ;; its own buffer encoding, so it cannot honour a serializer, compressor or
  ;; encryptor -- and silently accepting one is the failure mode konserve spent
  ;; a release removing from the other backends. A caller who asks for boring
  ;; here should be told it does not apply, not handed a store that quietly
  ;; wrote something else.
  ;;
  ;; Checked directly rather than through konserve's
  ;; `assert-encoding-supported!`, which defaults an unspecified serializer to
  ;; :FressianSerializer before comparing -- so an empty supported-set would
  ;; reject every caller, including the ones who asked for nothing. That helper
  ;; fits a backend whose default IS supported; this one supports none.
  (let [enc (merge (select-keys params [:default-serializer])
                   (select-keys (:config params) [:compressor :encryptor])
                   (select-keys (get-in params [:config :encoding])
                                [:serializer :compressor :encryptor]))
        ;; :BoringSerializer IS honoured now -- it is what this store writes.
        ;; Anything else still is not: the compressor and encryptor are
        ;; konserve's blob-header machinery, which this store bypasses.
        enc (cond-> enc
              (= :BoringSerializer (:serializer enc))       (dissoc :serializer)
              (= :BoringSerializer (:default-serializer enc)) (dissoc :default-serializer))]
    (when (seq enc)
      (throw (ex-info (str "konserve-lmdb does not use konserve's serializer, "
                           "compressor or encryptor: it stores values with its "
                           "own buffer encoding, so " (pr-str (vec (keys enc)))
                           " cannot be honoured. Use :type-handlers for custom "
                           "types.")
                      {:type :store-configuration-error
                       :backend "konserve-lmdb"
                       :requested enc}))))
  (let [dir (File. ^String path)]
    (when-not (.exists dir)
      (.mkdirs dir))
    (let [env (n/open-env path :map-size map-size :flags flags)]
      ;; detect-format! throws on four config errors, and the env is already
      ;; open by then. Leaking it holds LMDB's lock file, a reader-table slot
      ;; and the whole shared arena for the life of the process -- and a caller
      ;; catching the config error has no handle to close.
      (try
        (let [;; Legacy buffer-format handlers. Kept because blobs written
              ;; before this store spoke boring are still on disk and still
              ;; decode.
              handlers (or type-handlers (buf/create-handler-registry [] {}))
              {:keys [key-format versioned? navigable?]}
              (detect-format! env path format versioned? navigable?
                              (not (zero? (bit-and (long flags) n/MDB_RDONLY))))]
          ;; locks is always nil - we use LMDB transactions for atomicity
          ;; konserve.core's maybe-go-locked will skip locking for lock-free stores
          (let [store (->LMDBStore env path nil (atom {}) handlers registry index index-min
                                   ;; An index implies navigability: a blob
                                   ;; that cannot be navigated has no use for
                                   ;; one, and the index frame is written
                                   ;; alongside a stringref-free encoding.
                                   (boolean (or navigable? index))
                                   key-format versioned?)]
            ;; Built once and shared, because a context describes the OPTIONS
            ;; rather than any document -- see `nav-ctx`. Delayed so a store
            ;; that never navigates never pays for it.
            (assoc store
                   :nav-ctx (delay (nav/context (boring-opts store)))
                   ;; See `-conditional-write-domain`: without LMDB's lock
                   ;; table there is no writer exclusion to fence with.
                   :nolock? (not (zero? (bit-and (long flags) n/MDB_NOLOCK))))))
        (catch Throwable t
          (n/close-env env)
          (throw t))))))

(defn release-store
  "Release/close the LMDB store."
  [^LMDBStore store]
  (n/close-env (:env store)))

;;; Direct API - maximum performance, no konserve overhead
;;; Values stored directly without {:meta ... :value ...} wrapper.
;;; Use for datahike-style direct access where konserve metadata isn't needed.
;;;
;;; These functions:
;;; - Zero-copy decode from LMDB mmap
;;; - No async+sync wrapping, no go-try-
;;; - Single LMDB transaction for multi-* operations
;;; - Use store's type-handlers for custom types
;;; - NOT compatible with konserve.core API

;;; Direct API
;;;
;;; BYTES IN, BYTES OUT. This API exists for callers who want raw speed and are
;;; not using konserve's protocols, and choosing their codec for them is the
;;; opposite of that. It previously hardcoded the buffer format -- it honoured a
;;; user registry via :type-handlers, but only within that one format, so a
;;; caller who wanted boring, nippy, protobuf or raw bytes could not have them.
;;;
;;; The split this establishes:
;;;
;;;   THE STORE OWNS KEY ENCODING, BECAUSE IT OWNS ORDERING.
;;;   THE CALLER OWNS VALUE ENCODING, BECAUSE THEY OWN SEMANTICS.
;;;
;;; So keys stay structured under the store's encoding and values are opaque. A
;;; caller wanting EDN can reach for boring or konserve.serializers directly;
;;; one wanting to write straight through boring's write-indexed! no longer
;;; pays a round trip through our encoder to do it.

(defn get
  "Value bytes at `key`, or nil. Returns a copy, not a view into the mmap --
   the mapping is only valid inside a transaction."
  ^bytes [^LMDBStore store key]
  (n/lmdb-get (:env store) (encode-key (:key-format store) key)))

(defn get-decode
  "Zero-copy read: `decode-fn` is called with a ByteBuffer over LMDB's own
   mapping, inside the read transaction.

   The buffer is NOT valid after this returns, so decode-fn must consume it
   rather than retain it."
  [^LMDBStore store key decode-fn]
  (n/lmdb-get-decode (:env store) (encode-key (:key-format store) key) decode-fn))

(defn put
  "Store `value-bytes` at `key`. Returns the bytes."
  [^LMDBStore store key ^bytes value-bytes]
  (n/lmdb-put (:env store) (encode-key (:key-format store) key) value-bytes)
  value-bytes)

(defn del
  "Delete key. Returns true if key existed."
  [^LMDBStore store key]
  (n/lmdb-del (:env store) (encode-key (:key-format store) key)))

(defn multi-get
  "Get multiple values in a single transaction. Returns {key value-bytes},
   omitting keys that are absent."
  [^LMDBStore store keys]
  (let [env (:env store)
        key-format (:key-format store)]
    (reduce (fn [acc key]
              (if-let [data-bytes (n/lmdb-get env (encode-key key-format key))]
                (assoc acc key data-bytes)
                acc))
            {}
            keys)))

(defn multi-put
  "Store multiple [key value-bytes] pairs in a single transaction."
  [^LMDBStore store kvs]
  (let [key-format (:key-format store)]
    (n/lmdb-multi-put (:env store)
                      (mapv (fn [[key ^bytes value-bytes]]
                              [(encode-key key-format key) value-bytes])
                            kvs)))
  kvs)

;;; Ordered access
;;;
;;; konserve's protocols have no range or prefix query -- PEDNKeyValueStore is
;;; get/assoc/dissoc/keys -- so ordered access comes through konserve-lmdb's own
;;; surface. It is the reason format v2 exists: on a v1 store the byte order is
;;; (type, length, content), so a range scan would return a plausible WRONG set
;;; rather than fail, and these refuse rather than do that.

(defn- assert-ordered! [^LMDBStore store what]
  (when (identical? :v1 (:key-format store))
    (throw (ex-info (str what " needs format v2: this store's keys are not "
                         "order-preserving, so the result would be a plausible "
                         "wrong set rather than an error. Migrate the store "
                         "first.")
                    {:type :store-configuration-error :backend "konserve-lmdb"
                     :path (:path store) :key-format :v1}))))

(def ^:private range-spec-keys
  #{:from :to :from-inclusive? :to-inclusive? :prefix :reverse? :key-pred
    :limit :chunk-size
    ;; `fold` only -- the ranges ignore it. Whitelisted here rather than in a
    ;; second set because the point of this set is that a MISSPELLED key is
    ;; refused, and splitting it would let `:key?` through on one path.
    :keys?})

(defn- validate-spec!
  "Refuse a spec this range cannot honour.

   A misspelled `:reverse` or `:form` silently returns the WHOLE store in the
   wrong order rather than erroring, and that is the failure mode this codebase
   keeps finding: options accepted and ignored. Same reason connect-store
   refuses a serializer it cannot honour."
  [spec]
  (when-let [unknown (seq (remove range-spec-keys (keys spec)))]
    (throw (ex-info (str "Unknown range spec key(s) " (pr-str (vec unknown))
                         ". Supported: " (pr-str (sort range-spec-keys)))
                    {:type :store-configuration-error :spec spec})))
  (when-let [c (:chunk-size spec)]
    (when-not (and (integer? c) (pos? c))
      ;; chunk-size 0 silently returned an EMPTY range over a populated store
      (throw (ex-info (str ":chunk-size must be a positive integer, got " (pr-str c))
                      {:type :store-configuration-error :spec spec}))))
  (when-let [p (:prefix spec)]
    (when-not (sequential? p)
      (throw (ex-info (str ":prefix must be a sequence of tuple elements, got "
                           (pr-str p))
                      {:type :store-configuration-error :spec spec}))))
  spec)

(defn- range-bounds
  "Resolve a range spec to [start-bytes end-bytes], both nullable.

   :prefix                 -- tuple keys starting with these elements
   :from / :to             -- explicit user keys
   :from-inclusive? (true) -- false excludes every entry for the :from key
   :to-inclusive?  (false) -- true includes every entry for the :to key

   Two flags rather than a range-type enum: every bounded interval is some
   combination of them, since an exclusive bound is just the other end of that
   key's group. Closed, half-open and open intervals, one-sided bounds, and the
   unbounded scan all fall out of {} plus at most four keys."
  [{:keys [prefix from to from-inclusive? to-inclusive?] :as spec
    :or {from-inclusive? true}}]
  (when (and prefix (or (find spec :from) (find spec :to)))
    (throw (ex-info "Range spec takes :prefix or :from/:to, not both"
                    {:type :store-configuration-error :spec spec})))
  (if prefix
    (let [p (kk/tuple-prefix prefix)]
      [p (kk/prefix-upper-bound p)])
    [(when (find spec :from)
       (if from-inclusive? (kk/store-key from) (kk/group-upper-bound from)))
     (when (find spec :to)
       (if to-inclusive? (kk/group-upper-bound to) (kk/store-key to)))]))

(deftype Range [env opts decode-entry]
  ;; Seqable AND IReduceInit, rather than a `scan` function plus a parallel
  ;; `reduce-range` function. Implementing the interfaces is what makes the
  ;; whole of clojure.core work on a range -- reduce, transduce, into, first,
  ;; take, filter, sequence -- instead of offering a hand-picked subset under
  ;; new names. This mirrors boring's own cursors, which are Associative and
  ;; Seqable for the same reason.
  ;;
  ;; A Range holds NO RESOURCES and needs no closing: each chunk is its own
  ;; short read transaction. That falls out of the chunking that the freelist
  ;; forced, and it is why this can be a plain value rather than something the
  ;; caller has to release. The usual alternatives are an eager range that must
  ;; spill to disk on large results, or a lazy one that owns a cursor and has to
  ;; be closed; chunking avoids both, at the cost of not being a consistent
  ;; snapshot.
  clojure.lang.Seqable
  (seq [_]
    (seq (map decode-entry
              (cond-> (scan-entries env opts)
                (:dedupe? opts) dedupe-versions))))

  ;; The reduce path never builds the seq: it folds each chunk as it arrives, so
  ;; a reduction over a million entries allocates one chunk at a time.
  clojure.lang.IReduceInit
  (reduce [this f init]
    (if (:dedupe? opts)
      ;; A version group can straddle a chunk boundary, so the chunk-at-a-time
      ;; fold cannot dedupe on its own. Versioned ranges give up that
      ;; optimisation for correctness.
      (reduce f init (seq this))
      (let [{:keys [chunk-size reverse?]} opts]
        (loop [o opts acc init]
          (let [batch (n/scan-chunk env (assoc o :limit chunk-size))]
            (if (empty? batch)
              acc
            ;; Hand-rolled inner loop because clojure.core/reduce UNWRAPS a
            ;; `reduced`, which would lose the stop signal between chunks and
            ;; quietly keep scanning.
              (let [[acc' done?]
                    (loop [items (seq batch) acc acc]
                      (if-not items
                        [acc false]
                        (let [r (f acc (decode-entry (first items)))]
                          (if (reduced? r)
                            [@r true]
                            (recur (next items) r)))))]
                (cond
                  done?                        acc'
                  (< (count batch) chunk-size) acc'
                  :else
                  (let [last-key (first (peek batch))]
                    (recur (if reverse?
                             (assoc o :end last-key)
                             (assoc o :start (n/key-successor last-key)))
                           acc'))))))))))

  ;; Counted because `count` on an otherwise collection-like thing throwing
  ;; UnsupportedOperationException is a papercut on undamaged data -- the same
  ;; one boring's Items hit by implementing Seqable without Counted.
  ;;
  ;; O(n) I/O, unlike the constant time Counted usually implies. Counting a
  ;; database range means walking it; there is no stored total. It walks KEYS
  ;; ONLY even on an entry range, so it never touches a value page.
  clojure.lang.Counted
  (count [this]
    (if (:dedupe? opts)
      (count (seq this))
      (let [{:keys [chunk-size reverse?]} opts]
        (loop [o (assoc opts :values? false) n 0]
          (let [batch (n/scan-chunk env (assoc o :limit chunk-size))
                n' (+ n (count batch))]
            (if (< (count batch) chunk-size)
              n'
              (let [last-key (first (peek batch))]
                (recur (if reverse?
                         (assoc o :end last-key)
                         (assoc o :start (n/key-successor last-key)))
                       n'))))))))

  clojure.lang.Sequential

  Object
  (toString [_]
    (str "#konserve-lmdb/Range[" (if (:values? opts) "entries" "keys")
         (when (:reverse? opts) " reverse") "]")))

(defn- make-range
  ([store spec values? decode-entry what] (make-range store spec values? decode-entry what nil))
  ([^LMDBStore store spec values? decode-entry what row-fn]
   (assert-ordered! store what)
   (validate-spec! spec)
   (let [[start end] (range-bounds spec)
        ;; An unbounded scan stops BEFORE the reserved space rather than
        ;; filtering per entry -- see `reserved-lower-bound`.
         end (or end reserved-lower-bound)
         kf (:key-format store)
        ;; Pushed down to the cursor: a key the predicate rejects never has its
        ;; value copied out of the mapping, let alone decoded.
         key-pred (when-let [kp (:key-pred spec)]
                    (fn [kb] (kp (decode-key kf kb))))
         versioned? (boolean (:versioned? store))
        ;; A VERSIONED RANGE KEEPS THE COPYING PATH. `dedupe-versions` groups
        ;; raw rows by key and inspects them for tombstones after the chunk has
        ;; been read, which a row-fn -- running inside the transaction, before
        ;; dedupe can see the group -- cannot serve. The zero-copy win is on
        ;; large blobs; buying it here would mean moving dedupe into the
        ;; transaction for no measured gain.
         rf (when-not versioned? row-fn)
        ;; When the row-fn is declined, the SAME function still has to run --
        ;; just later, against the copied bytes. Without this a versioned
        ;; `project` would hand back raw blobs where every other store returns
        ;; projected values.
         decode-entry (if (and row-fn (nil? rf))
                        (fn [[kb vb]] (decode-entry [kb (row-fn kb vb)]))
                        decode-entry)
         r (->Range (:env store)
                    (cond-> {:start start :end end
                    ;; Versioned key-only scans must still read values: a
                    ;; tombstone IS a zero-length value, and there is no way to
                    ;; tell "deleted" from "not requested" without looking.
                             :values? (or values? versioned?)
                             :dedupe? versioned?
                             :reverse? (boolean (:reverse? spec))
                             :key-pred key-pred
                             :chunk-size (:chunk-size spec default-chunk-size)}
                      rf (assoc :row-fn rf))
                    decode-entry)]
     (if-let [n (:limit spec)] (take n r) r))))

(defn scan
  "Ordered `[user-key value]` pairs over a range.

   (scan store {:prefix [:user]})
   (scan store {:from \"a\" :to \"m\"})
   (scan store)                        ; the whole store, in key order

   :from is inclusive, :to exclusive; pass :to-inclusive? true to include every
   entry for the :to key. :limit bounds the result.

   Returns a Range: seqable and reducible, so `reduce`, `transduce`, `into`,
   `first` and `take` all work on it directly."
  ([store] (scan store {}))
  ([^LMDBStore store spec]
   (let [kf (:key-format store)]
     (make-range store spec true
                 (fn [[kb vb]]
                   (let [key (decode-key kf kb)]
                     [key (try (let [value (store-decode-value store vb)]
                                 ;; A Direct-API blob can DECODE FINE and still
                                 ;; be meaningless here -- arbitrary bytes are
                                 ;; often valid CBOR. So check for the konserve
                                 ;; wrapper structurally rather than relying on
                                 ;; the codec to fail. -get-in makes the same
                                 ;; check for the same reason.
                                 (when (identical? ::no-wrapper value)
                                   (throw (ex-info "no konserve metadata wrapper" {})))
                                 value)
                               (catch Exception e
                                 ;; Almost always a Direct-API blob: those carry
                                 ;; no {:meta ... :value ...} wrapper, so the
                                 ;; codec fails with a byte-level message that
                                 ;; names neither the key nor the cause.
                                 (throw (ex-info
                                         (str "Could not decode the value at key "
                                              (pr-str key)
                                              ". If it was written with the Direct "
                                              "API (store/put), it has no konserve "
                                              "metadata wrapper and cannot be read "
                                              "by scan -- use store/get, and keep "
                                              "the two APIs in separate stores.")
                                         {:type :konserve-lmdb/undecodable-value
                                          :key key} e))))]))
                 "scan"))))

(defn scan-keys
  "Ordered user keys over a range.

   Reads no value pages at all, so a prefix scan over a million entries touches
   only key bytes -- this is the operation the encoding pays for twice over."
  ([store] (scan-keys store {}))
  ([^LMDBStore store spec]
   (let [kf (:key-format store)]
     (make-range store spec false (fn [[kb _]] (decode-key kf kb)) "scan-keys"))))

(defn project
  "Ordered `[user-key projected]` over a range, WITHOUT materialising the blobs.

   `path` is a `get-in`-style path into the stored value:

     (s/project store {:prefix [\"user\"]} [:profile :address :city])

   The store's Range picks the rows; `boring.nav` picks the columns. Neither
   decodes what it does not need, so a projection over a million blobs
   allocates per field rather than per document. Measured against a full decode
   of the same blob: 0.8 us versus 19.7 us at 8 KB, 129 us versus 4.3 ms at
   1.4 MB -- the gap widens with size.

   REQUIRES A NAVIGABLE STORE (`:navigable? true` or `:index`), which is
   stringref-free -- see `encode-boring` for why that is a correctness
   requirement here and not just a size trade. This refuses rather than
   silently falling back to decoding, because a silent fallback would make the
   whole point of the call disappear into a performance mystery.

   The cursor never escapes: `nav/value` is called inside the read transaction
   and only plain values are returned."
  ([store spec path] (project store spec path nil))
  ([^LMDBStore store spec path not-found]
   (assert-ordered! store "project")
   (when-not (:navigable? store)
     (throw (ex-info (str "project needs a navigable store. This one writes "
                          "stringref-compressed blobs, which cannot be "
                          "navigated -- a cursor holds an offset and cannot "
                          "resolve a reference defined earlier in the stream. "
                          "Reconnect with :navigable? true (about +17% size) "
                          "or use scan, which decodes.")
                     {:type :store-configuration-error
                      :backend "konserve-lmdb" :path (:path store)})))
   (let [kf (:key-format store)
         ;; ONE CONTEXT FOR THE WHOLE SCAN, not one per blob. A context carries
         ;; boring's encoded-key cache, and a path's keys are a fact about the
         ;; path rather than about any document -- so opening a source per blob
         ;; from a plain options map re-encoded every step of `full` for every
         ;; row. Measured on 229-byte blobs: 1.535 us per document against
         ;; 0.365 us through a context, with encoding the four keys of
         ;; [:value :profile :address :city] alone accounting for 0.711 us.
         ;;
         ;; The per-document state -- the index, the shape cache -- still
         ;; belongs to each source. Only the key cache is shared, because only
         ;; it is document-independent.
         ctx (nav/context (boring-opts store))
         ;; ROOTING THE PATH IS A PER-BLOB DECISION, because the layout is.
         ;; A split blob states where its value item begins, so navigation starts
         ;; there and the user's path is used verbatim. A v2 blob wraps the
         ;; value in `{:meta .. :value ..}`, so the path has to be rooted at
         ;; `:value` and every row pays to walk past the metadata first --
         ;; which is what the split layout exists to stop doing. Either way callers
         ;; say what they mean about their data, not about our envelope.
         path (vec path)
         wrapped-path (into [:value] path)]
     (make-range store spec true
                 (fn [[kb v]] [(decode-key kf kb) v])
                 "project"
                 ;; RUN INSIDE THE TRANSACTION, against a ByteSource over the
                 ;; mapping rather than a copy of it. `nav/source` takes either,
                 ;; so this same function serves both paths -- the row-fn one
                 ;; here and the copying one a versioned store falls back to.
                 ;;
                 ;; It realises before returning, which is the contract
                 ;; `n/scan-chunk` states for a row-fn: the source is bound to
                 ;; the scan's arena and reading it afterwards raises
                 ;; IllegalStateException.
                 ;; ONE SOURCE FOR THE WHOLE SCAN, re-pointed per row.
                 ;;
                 ;; A store hands out a fresh blob per row, so building a source
                 ;; per row is a source per row -- and once the lookup itself
                 ;; became allocation-free that was ALL a projection allocated.
                 ;; `nav/re-point!` reuses the Reader, the Nav, the probe cache
                 ;; and the root cursor, so a million rows build one of each.
                 ;;
                 ;; Safe across rows because the row-fn realises before it
                 ;; returns -- `n/scan-chunk`'s contract -- so nothing survives
                 ;; the mapping it was read from, and re-pointing is what makes
                 ;; the next row's bytes the ones being read.
                 (let [reuse (volatile! nil)]
                   (fn [kb src]
                     (let [split? (split? src)
                           ;; THE VIEW, not the blob and an offset. Starting at
                           ;; the value's first byte is what lets `boring.nav`
                           ;; see its stringref envelope -- see `value-source`.
                           ;; A v2 blob has no split header, so it is its own
                           ;; document and needs no view.
                           ;; ONLY FOR AN INDEXED SPLIT BLOB. The view exposes
                           ;; the value half's first byte, which is the point --
                           ;; and also the hazard: a LEGACY stringref value
                           ;; (written when the store was not navigable, so no
                           ;; frame) then shows an envelope with no pointer
                           ;; table behind it, and `nav/source` refuses a blob
                           ;; it used to accept. At blob level that envelope was
                           ;; invisible, since byte 0 belonged to the metadata.
                           ;; Mixed stores are the norm here, so the view is
                           ;; taken only where a frame is expected to back it.
                           viewed? (and split? (:index store))
                           vsrc (if viewed? (value-source src (value-offset src)) src)
                           c (try
                               (if-let [c @reuse]
                                 (nav/re-point! c vsrc)
                                 (vreset! reuse (nav/cursor (nav/source vsrc ctx) 0)))
                               (catch clojure.lang.ExceptionInfo e
                                 ;; A STRINGREF BLOB CANNOT SHARE THE REUSED
                                 ;; READER. Its references resolve against a
                                 ;; table built while decoding, and a
                                 ;; re-pointed Reader still holds the PREVIOUS
                                 ;; blob's -- so boring refuses rather than
                                 ;; resolving against the wrong one.
                                 ;;
                                 ;; Such a blob is still navigable: nav has no
                                 ;; view for the tag, falls back to realising
                                 ;; it, and answers correctly. So it gets a
                                 ;; source of its own rather than a refusal --
                                 ;; a store holds a mix of encodings
                                 ;; indefinitely and the caller did not choose
                                 ;; which rows are old.
                                 (if (= :boring/stringref-not-navigable
                                        (:type (ex-data e)))
                                   (nav/cursor (nav/source vsrc ctx) 0)
                                   (throw e))))
                           ;; THE ROOT, and the condition is load-bearing.
                           ;;
                           ;; In the view, a split value starts at byte 0. Only
                           ;; an INDEXED one may have an envelope to step past,
                           ;; and only then is it safe to step: the frame is
                           ;; what carries the pointer table a reference
                           ;; resolves through. A LEGACY stringref blob -- v2,
                           ;; or split-but-unindexed -- has no table, so nav
                           ;; must stay ON the tag and realise, which is what
                           ;; answers it correctly.
                           root (cond
                                  viewed? (nav/root-offset c)
                                  split? (value-offset src)
                                  :else 0)
                           off (try
                                 ;; `nav/walk-from`, not a hand-rolled reduce
                                 ;; over `get`. Same answers -- boring pins that
                                 ;; by property against `walk` -- with no cursor
                                 ;; per step and none for the result, and it
                                 ;; CONSULTS THE INDEX at every step, which
                                 ;; nothing written here could do.
                                 ;;
                                 ;; This namespace has now had two different
                                 ;; walkers of its own, and both got an integer
                                 ;; step wrong in different directions. Borrowing
                                 ;; boring's is how that stops recurring.
                                 (nav/walk-from c root
                                                (if split? path wrapped-path))
                                 (catch Exception e
                                   ;; Almost always a blob written before the
                                   ;; store became navigable. Stores mix freely
                                   ;; on read, so this is a per-key condition
                                   ;; rather than a store-level one.
                                   (unnavigable-value! (decode-key kf kb) e)))]
                       ;; -1 IS ABSENT; -2 MEANS "there, but no offset names
                       ;; it". The second is how an older stringref blob reads:
                       ;; nav has no view for the tag, so it REALISES rather
                       ;; than pointing, and there is nothing to return an
                       ;; offset for. `walk` hands the value over directly, so
                       ;; that is the fallback -- slower, and only for the rows
                       ;; that need it. Treating -2 as absent would answer
                       ;; not-found for a key that is present, which is the
                       ;; bug class this store has had twice.
                       (cond
                         (= -2 (long off))
                         (let [cur (nav/walk (nav/cursor c root)
                                             (if split? path wrapped-path))]
                           (if cur (nav/value cur) not-found))

                         (neg? (long off)) not-found
                         :else (nav/value-at c off)))))))))

;;; Folding
;;;
;;; `project` returns a Range, which is a value: seqable, reducible, and made of
;;; `[user-key projected]` pairs. Those pairs are most of what it costs. A fold
;;; has no pairs to build, so it can go straight from LMDB's cursor to the
;;; caller's accumulator -- one Reader, one buffer, both reused for the whole
;;; scan, and nothing allocated per row that is not the answer.
;;;
;;; This is the loop SQLite runs. `jsonLookupStep` in sqlite/src/json.c walks an
;;; object by reading a header, comparing the label bytes, and skipping the
;;; value on a miss; `find-field` below is `bytesEqualAt` and `skipFrom` doing
;;; exactly that. Measured over 20k 124-byte rows, one field, ONE RUN:
;;;
;;;   LMDB cursor floor, nothing read     0.023 us/row
;;;   a hand-rolled loop, no API at all   0.116
;;;   fold, :keys? false                  0.130
;;;   fold, with keys                     0.216-0.235
;;;   reduce over a project Range         0.439
;;;   project, into []                    0.461
;;;   SQLite JSONB, same query           ~0.100   (reference, separate run)
;;;   Postgres JSONB                     ~0.130   (reference, separate run)
;;;
;;; THE API IS NO LONGER IN THE WAY: a fold measures the same as the hand-rolled
;;; loop it was modelled on, within a spread that run-to-run noise covers. It got
;;; there by removing the two allocations that were per-row rather than per
;;; answer -- the MemorySegment pair behind every value read, and the key array
;;; copied only to test a range bound. What is left above the cursor floor is
;;; the work: copy the row, walk it, materialise one field.
;;;
;;; Two things still separate this from SQLite, and neither is the codec:
;;;
;;;   THE KEY, worth 0.05-0.07 us/row, and unavoidable if the caller wants one
;;;   -- it is a String, a vector and a boxed Long that have to exist. Hence
;;;   `:keys? false`, which is not a micro-optimisation.
;;;
;;; THE ENVELOPE IS GONE. It used to cost about 0.06 us/row: reaching `:value`
;;; meant skipping the whole `:meta` map, on every row, because within one CBOR
;;; map one of the two accesses must walk past the other. The split layout puts
;;; metadata's LENGTH in front instead, so both are constant-time from one key
;;; -- see `split-tag`. Measured in isolation over the same rows, one field:
;;; 0.163 us/row through the envelope against 0.091 through the split, where 0.086
;;; is what a bare value with no metadata at all reaches.
;;;
;;; What remains above SQLite is the USER KEY, at 0.05-0.07 us/row, and it is
;;; not reducible: a String, a vector and a boxed Long have to exist for the
;;; caller to be handed one. That is what `:keys? false` is for, and it is why
;;; it is not a micro-optimisation.

(defn- find-field
  "Offset of the value for `probe` in the map at `off`, or -1.

   `bytesEqualAt` is the memcmp and `skipFrom` is the header-read-and-advance,
   so this is jsonLookupStep with boring's names on it. Linear, like SQLite's
   -- an index frame would let it jump, but a small map is walked faster than a
   frame is validated."
  ^long [^Reader r ^long off ^bytes probe]
  (let [n (.headArgAt r off)]
    (loop [i 0 p (.headEndAt r off)]
      (if (>= i n)
        -1
        (if (.bytesEqualAt r p probe)
          (.skipFrom r p)
          (recur (inc i) (.skipFrom r (.skipFrom r p))))))))

(defn- nth-field
  "Offset of element `i` of the array at `off`, or -1.

   An integer path step means an INDEX, not a key. `project` learned this the
   hard way: boring's Cursor answers `get` with an integer as nil on a plain
   array, so a path through a vector silently produced the not-found value."
  ^long [^Reader r ^long off ^long i]
  (let [n (.headArgAt r off)]
    (if (or (neg? i) (>= i n))
      -1
      (loop [k 0 p (.headEndAt r off)]
        (if (= k i) p (recur (inc k) (.skipFrom r p)))))))

(defn- walk-path
  "Offset of the value at the end of `steps` from `root`, or -1 if any step is
   absent.

   `steps` is the path already COMPILED into an object array: probe bytes for a
   key step, a boxed Long for an index step. Encoding a path's keys per row
   measured 0.711 us of a 1.535 us document read, which is why nothing here
   encodes anything.

   TWO PARALLEL ARRAYS rather than one of mixed type, so the per-step dispatch
   is a null check. Asking `integer?` would be a chain of five instanceof
   checks, and asking `bytes?` is a class lookup plus a component-type
   comparison; both run per step per row, and neither is needed when the shape
   of the path is known before the scan starts.

   AN INTEGER STEP MEANS INDEX ON AN ARRAY AND KEY ON A MAP, decided from the
   CONTAINER, not from the path. This treated every integer as a position, so
   `[1]` into `{0 \"a\" 1 \"b\"}` read `headArgAt` on a MAP head -- the pair
   count -- and indexed positionally through alternating key/value slots,
   landing on the first value. It returned \"a\" where the truth is \"b\":
   a silently wrong value, not a miss. `project` had the mirror of the same bug
   and returned nil. boring's own cursor gets this right, which is what caught
   it. So an integer step compiles to BOTH forms and the walker picks by major."
  ^long [^Reader r ^long root ^objects compiled]
  (let [^objects probes (aget compiled 0)
        ^longs idxs (aget compiled 1)
        ^booleans ints? (aget compiled 2)
        n (alength probes)]
    (loop [i 0 off root]
      (if (or (neg? off) (= i n))
        off
        (recur (inc i)
               ;; major 4 is an array. An integer step over one is a POSITION;
               ;; everything else -- including an integer over a map, where the
               ;; integer is the key -- is a key lookup.
               (if (and (aget ints? i) (= 4 (.majorAt r off)))
                 (nth-field r off (aget idxs i))
                 (find-field r off ^bytes (aget probes i))))))))

(def ^:private max-copy-bytes
  "Rows at or below this are copied into a reused heap buffer; larger ones are
  navigated in place.

  Two costs cross here. Copying buys boring's byte[] fast path, which skips the
  ByteSource interface entirely and is worth 14-50% on the accessors -- cheap
  when the row is small. Above that the copy IS the document, and copying a
  document to read one field of it defeats the point of navigating at all.

  Measured on this machine, same lookup either way: a 120-byte row is ~3.5%
  faster copied, a 25 KB row is 9.4x faster navigated in place. 8 KiB sits
  between them with room to spare on both sides; the crossover is not sharp, so
  precision here would be false."
  8192)

(defn- fold-chunk
  "Reduce up to `:limit` rows of a range inside ONE short read transaction.

   Returns `[acc n last-key done?]`. `done?` means the range is exhausted --
   either the cursor ran out, the bound was crossed, or `step` reduced.

   `step` is `(fn [acc key-bytes kv dv arena])` and runs INSIDE the
   transaction, which is the whole point: the row is still mapped, so it can be
   read without being copied out first. It may return a `reduced`.

   `key-bytes` is nil unless something asked for it; `kv` is the cursor's key
   slot, still valid here, so a step needing the key only on a FAILURE path can
   copy it there and pay nothing per row.

   ONE SHORT TRANSACTION PER CHUNK, for the reason `n/scan-chunk` gives: a scan
   holding a single long-lived read transaction pins LMDB's freelist, so GC's
   freed pages are never reused and the map grows exactly when collection was
   supposed to stop it. A fold is not exempt from that just because it is fast."
  [env {:keys [^bytes start ^bytes end limit reverse? key-pred need-key?]} step acc0]
  (let [limit (long limit)
        ;; A predicate is handed the decoded key, so it forces the copy too.
        need-key? (boolean (or need-key? key-pred))]
    (n/with-read-txn [txn env]
      (n/with-cursor [cur txn]
        (n/with-cursor-scope [ar kv dv]
          (loop [acc acc0, n 0, first? true]
            (if (>= n limit)
              ;; THE RESUME KEY IS READ HERE, once, rather than threaded through
              ;; the loop. This exit does not advance the cursor -- the test is
              ;; at the top and the advance is at the bottom -- so `kv` still
              ;; holds the last row consumed. Every OTHER exit reports the range
              ;; exhausted, and an exhausted range is never resumed, so no other
              ;; path needs a key at all.
              [acc n (when (pos? n) (n/read-mdb-val kv)) false]
              (let [[op seek]
                    (cond
                      (and first? reverse?) (if end [n/MDB_SET_RANGE end] [n/MDB_LAST nil])
                      first?                (if start [n/MDB_SET_RANGE start] [n/MDB_FIRST nil])
                      reverse?              [n/MDB_PREV nil]
                      :else                 [n/MDB_NEXT nil])
                    found (n/cursor-get! cur ar kv dv op seek)
                    ;; Seeking to `end` lands ON or AFTER it, so step back once
                    ;; to reach the first key actually inside the range. If
                    ;; `end` is past every key, SET_RANGE fails and MDB_LAST is
                    ;; the correct entry point. Same dance as `n/scan-chunk`.
                    found (if (and first? reverse? end)
                            (if found
                              (n/cursor-get! cur ar kv dv n/MDB_PREV nil)
                              (n/cursor-get! cur ar kv dv n/MDB_LAST nil))
                            found)]
                (if-not found
                  [acc n nil true]
                  ;; THE BOUND IS TESTED AGAINST THE MAPPING when the key is not
                  ;; wanted anyway. It runs on every row and usually decides on
                  ;; the first byte, so allocating a key array for it alone was
                  ;; the one per-row allocation left -- and it was avoidable.
                  ;;
                  ;; When the key IS wanted, copy first and compare the array:
                  ;; reading the mapping a byte at a time is slower than reading
                  ;; an array a byte at a time, so doing both costs more than
                  ;; either. Measured the wrong way round first -- the
                  ;; segment-always version regressed the with-keys fold from
                  ;; 0.247 to 0.372 us/row while improving the without-keys one.
                  (let [kb (when need-key? (n/read-mdb-val kv))
                        out? (if reverse?
                               (and start (neg? (if kb (n/ubcmp kb start)
                                                    (n/ubcmp-mdb-val kv start))))
                               (and end (not (neg? (if kb (n/ubcmp kb end)
                                                       (n/ubcmp-mdb-val kv end))))))]
                    (cond
                      out? [acc n nil true]
                      ;; A rejected key costs the key copy and nothing else, and
                      ;; does NOT count toward the chunk limit -- otherwise a
                      ;; selective predicate would return short chunks and the
                      ;; stitching above would read them as the end of the range.
                      (and key-pred (not (key-pred kb)))
                      (recur acc n false)
                      :else
                      (let [r (step acc kb kv dv ar)]
                        (if (reduced? r)
                          [@r n nil true]
                          (recur r (inc n) false))))))))))))))

(defn project-reduce
  "Reduce a projection over a key range, without materialising rows.

   (project-reduce store {:prefix [\"user\"]} [[:profile :city] [:revenue]]
                   (fn [acc key [city revenue]]
                     (update acc city (fnil + 0.0) revenue))
                   {})

   `paths` is a VECTOR OF PATHS, each a `get-in`-style path into the stored
   value exactly as `project` takes one, with integer steps indexing vectors.
   `f` is `(fn [acc user-key vals] acc)`, or `(fn [acc vals] acc)` when the
   spec carries `:keys? false`. `vals` is a vector with one entry per path, in
   order, `not-found` wherever a path is absent -- so a scan over documents of
   different shapes is the ordinary case rather than an error. `f` may return
   `reduced` to stop, and that stops the SCAN, not just the reduction.

   ONE PASS FOR EVERY FIELD YOU NAME. This is the point of taking several
   paths: a group-by-and-sum needs two fields, and with one path per call that
   is two full scans plus a join. Measured over 20k rows, grouping revenue by
   city: 0.967 us/row through two scans against 0.203 through one call, and
   each additional path after the first costs about 0.03.

   A VECTOR RATHER THAN TRAILING ARGUMENTS, and it is not a compromise. The
   obvious alternative -- `(f acc k v1 v2 ...)` with an arity per path count --
   measured SLOWER at every arity tried (2 paths: 0.222 against 0.203; 4 paths:
   0.322 against 0.284), because filling an object array in a tight loop and
   wrapping it with `createOwning` beats a chain of closure calls. It also
   needs no arity ceiling and no cliff beyond it, and it is the shape a caller
   wants when the paths are computed rather than written out -- which is the
   case whenever the schema is only partly known.

   WHY THIS IS NOT `(reduce f init (project ...))`. A Range yields
   `[user-key projected]` pairs, and building them is most of what a projection
   costs -- a decoded key, a boxed value and a pair vector per row, none of
   which an aggregate keeps. Measured over 20k rows in one run: 0.461 us/row
   into a vector, 0.439 reducing the same Range, 0.203 through this.

   THE NAME. This was `fold`, which was wrong twice over: `fold` in Clojure is
   `clojure.core.reducers/fold`, a PARALLEL reduce-and-combine, and this is a
   strictly sequential cursor walk; and it said nothing about the projection,
   which is the whole reason it is fast. `project` yields the same rows lazily
   as pairs; this reduces them eagerly without building any.

   REQUIRES A NAVIGABLE STORE, for the reason `project` does: stringref blobs
   cannot be navigated at all, since a cursor holds an offset and cannot
   resolve a reference defined earlier in the stream.

   ON A VERSIONED STORE THIS IS CORRECT BUT NOT FAST. Dedupe needs to group a
   key's versions and inspect them for tombstones AFTER the rows have been
   read, which a reduction running inside the transaction cannot do -- so it
   falls back to reducing over `project`, answering identically and buying
   nothing. Declining outright would be worse: a caller would have to branch on
   a property of the store to get a right answer at all.

   THE VALUES ARE REALISED BEFORE `f` SEES THEM. Nothing lazy over LMDB's
   mapping escapes the transaction; only the accumulator outlives the scan. `f`
   may keep the vector it is handed."
  ([store spec paths f init] (project-reduce store spec paths f init nil))
  ([^LMDBStore store spec paths f init not-found]
   (assert-ordered! store "project-reduce")
   (validate-spec! spec)
   ;; `[:city]` is one path of one step and `[[:city]]` is a vector of one
   ;; path, and nothing in the data distinguishes them -- so the mistake is
   ;; caught here rather than silently walking `:c`, `:i`, `:t`... as steps.
   (when-not (and (sequential? paths) (seq paths) (every? sequential? paths))
     (throw (ex-info (str "paths must be a non-empty vector OF PATHS, each a "
                          "vector of steps -- [[:city] [:revenue]], not "
                          "[:city]. Got " (pr-str paths))
                     {:type :store-configuration-error :paths paths})))
   (when-not (:navigable? store)
     (throw (ex-info (str "project-reduce needs a navigable store. This one "
                          "writes stringref-compressed blobs, which cannot be "
                          "navigated -- a cursor holds an offset and cannot "
                          "resolve a reference defined earlier in the stream. "
                          "Reconnect with :navigable? true (about +17% size).")
                     {:type :store-configuration-error
                      :backend "konserve-lmdb" :path (:path store)})))
   ;; `clojure.core/get`: this namespace excludes `get` and defines its own,
   ;; which takes a store and a key.
   (let [keys? (clojure.core/get spec :keys? true)
         n-paths (count paths)]
     (if (:versioned? store)
       ;; Correct, not fast -- see the docstring. One `project` per path,
       ;; zipped, so the answer is identical to the fast path's.
       (let [columns (mapv #(into {} (project store (dissoc spec :keys?) % not-found))
                           paths)
             order (mapv first (project store (dissoc spec :keys?) (first paths) not-found))]
         (reduce (fn [acc k]
                   (let [vals (mapv #(clojure.core/get % k not-found) columns)]
                     (if keys? (f acc k vals) (f acc vals))))
                 init order))
       (let [opts (assoc (boring-opts store) :stringref false)
             ;; PROBES ENCODED ONCE, not once per row. This is what a compiled
             ;; access path is: the shape of the query is known before the scan
             ;; starts, so the only per-row work is comparing bytes.
             ;; See `walk-path` for why the two step kinds live in separate
             ;; arrays rather than one of mixed type.
             ;;
             ;; TWO COMPILED FORMS PER PATH, because the layout is a per-blob
             ;; fact. In a split blob the value is its own item at a stated
             ;; offset, so the user's path is walked verbatim from there. In an
             ;; envelope blob it is nested under `:value`, so the path gains a
             ;; step -- and that step is the one that walks past the whole
             ;; metadata map, on every row.
             ;; An object-array PAIR, not a Clojure vector, because the
             ;; per-row loop below reaches into it with `aget`.
             ;; EVERY step gets a probe, integers included -- an integer is a
             ;; perfectly good map key and encodes as one. `ints?` records
             ;; which steps could ALSO be positions, and `walk-path` decides
             ;; from the container it is standing on.
             compile-path (fn [steps]
                            (object-array
                             [(object-array (map #(boring/encode % opts) steps))
                              (long-array (map #(if (integer? %) (long %) 0) steps))
                              (boolean-array (map integer? steps))]))
             compiled (object-array (map #(compile-path (vec %)) paths))
             wrapped (object-array (map #(compile-path (into [:value] %)) paths))
             [start end] (range-bounds spec)
             end (or end reserved-lower-bound)
             ;; `store-key->user-key` directly rather than `decode-key`, which
             ;; branches on the key format per call. `assert-ordered!` above has
             ;; already refused a v1 store, so the branch has one answer.
             key-pred (when-let [kp (:key-pred spec)]
                        (fn [kb] (kp (kk/store-key->user-key kb))))
             chunk (:chunk-size spec default-chunk-size)
             reverse? (boolean (:reverse? spec))
             ;; ONE Reader and ONE buffer for the whole scan, rebound per row.
             ;; The buffer is FIXED at the copy threshold and never grows: a row
             ;; too large for it is one that should be navigated in place
             ;; anyway, so growth would only ever produce a buffer the next
             ;; branch declines to use. That removes the volatile, its two
             ;; derefs per row, and the capacity check.
             r (Reader. (byte-array 0))
             buf (byte-array max-copy-bytes)
             ;; `reset(byte[], int)` rather than `reset(byte[])`. The buffer
             ;; outlives the row in it, and without a length the reader's limit
             ;; stays at the BUFFER'S capacity -- so a truncated row is checked
             ;; against bytes the previous row left behind and decodes to a
             ;; plausible wrong value instead of raising. boring grew the
             ;; overload for this; see its Reader.reset(byte[], int).
             read-row (fn [kv dv ar]
                        (let [size (n/mdb-val-size dv)]
                          ;; A zero-length value is a versioned tombstone, which
                          ;; this path never sees, or a corrupt row -- every
                          ;; path reads as absent either way.
                          (if-not (pos? size)
                            (vec (repeat n-paths not-found))
                            (do
                              (if (<= size max-copy-bytes)
                                (.reset r buf (int (n/copy-mdb-val! dv buf)))
                                (.reset r ^ByteSource
                                        (SegmentSource. (second (n/read-mdb-val-segment dv ar)))))
                              ;; The layout is read off the blob, one byte,
                              ;; rather than assumed from the store: a store
                              ;; holds a mix of both indefinitely and no
                              ;; migration is needed to READ one.
                              (let [split? (= split-tag (.byteAt r 0))
                                    root (if split? (+ split-header-size (.u32At r 1)) 0)]
                                (if (and (= 0xD9 (.byteAt r root))
                                         (= 0x01 (.byteAt r (+ root 1)))
                                         (= 0x00 (.byteAt r (+ root 2))))
                                  ;; A STRINGREF ITEM IS REALISED, NOT REFUSED.
                                  ;; The compiled walker cannot navigate one --
                                  ;; it reads the tag-256 head's argument as an
                                  ;; entry count and runs off the end -- but
                                  ;; boring can simply DECODE it, which is what
                                  ;; `nav` does for the same shape, and the
                                  ;; answer is right. Slow, per row, and correct
                                  ;; beats a refusal: a store holds a mix of
                                  ;; encodings indefinitely and the caller did
                                  ;; not choose which rows are old.
                                  ;;
                                  ;; I had this backwards and shipped a guard
                                  ;; that REFUSED rows boring answers correctly.
                                  (let [v (.readFrom r root)
                                        out (object-array n-paths)]
                                    (dotimes [i n-paths]
                                      (aset out i (let [x (clojure.core/get-in v (nth paths i) ::none)]
                                                    (if (identical? ::none x) not-found x))))
                                    (clojure.lang.LazilyPersistentVector/createOwning out))
                                  ;; An object array filled in place, then handed
                                  ;; to `createOwning`, which takes ownership
                                  ;; rather than copying. Measured faster than a
                                  ;; transient vector AND faster than an arity
                                  ;; specialised per path count -- see the
                                  ;; docstring.
                                  (let [out (object-array n-paths)]
                                    (dotimes [i n-paths]
                                      (let [pi (aget ^objects (if split? compiled wrapped) i)
                                            off (walk-path r root pi)]
                                        (aset out i (if (neg? off) not-found (.readFrom r off)))))
                                    (clojure.lang.LazilyPersistentVector/createOwning out))))))))
             ;; Two step functions rather than one branching on `keys?` per row.
             step (if keys?
                    (fn [acc kb kv dv ar]
                      (f acc (kk/store-key->user-key kb) (read-row kv dv ar)))
                    (fn [acc _kb kv dv ar] (f acc (read-row kv dv ar))))]
         (loop [s start, e end, acc init, remaining (or (:limit spec) Long/MAX_VALUE)]
           (if-not (pos? (long remaining))
             acc
             (let [lim (min (long chunk) (long remaining))
                   [acc' n last-key done?]
                   (fold-chunk (:env store)
                               {:start s :end e :limit lim
                                :reverse? reverse? :key-pred key-pred
                                :need-key? keys?}
                               step acc)]
               (if (or done? (< (long n) lim))
                 acc'
                 ;; Resume past the last entry seen. Forward that is
                 ;; last-key||0x00, the smallest key strictly greater; backward
                 ;; the last key itself becomes the new EXCLUSIVE upper bound,
                 ;; since the scan wants keys below it. Same stitching as
                 ;; `scan-entries`, and getting the reverse case wrong here does
                 ;; not return a short answer -- it never terminates.
                 (let [remaining' (- (long remaining) (long n))]
                   (if reverse?
                     (recur s last-key acc' remaining')
                     (recur (n/key-successor last-key) e acc' remaining'))))))))))))

(defn current-sequence
  "Allocate and return the store's current sequence.

   Needed to take a pin or run GC. This ALLOCATES rather than peeking, so the
   value is guaranteed not to be reused by a later write -- a peeked sequence
   could be handed out again and a pin taken on it would protect the wrong
   point."
  ^long [^LMDBStore store]
  (n/with-write-txn [txn (:env store)] (next-sequence! txn)))

(defn latest
  "The current value of `key` in a versioned store, decoded. Nil if absent or
   tombstoned."
  [^LMDBStore store key]
  (when-let [vb (current-value-bytes store key)]
    (:value (store-decode store vb))))

(defn as-of
  "The value of `key` as of `pin`, decoded. Nil if it did not exist then.

   `pin` is a `Pin` from `with-pin` or a bare sequence. A Pin that has outlived
   its lease throws rather than answering."
  [^LMDBStore store key pin]
  (when-let [[_ vb] (v/as-of (:env store) key pin)]
    (when-not (v/tombstone? vb) (:value (store-decode store vb)))))

(defn history
  "Every version of `key`, newest first, as `[sequence value]` with values
   decoded. A tombstone appears as `[sequence ::deleted]`."
  [^LMDBStore store key]
  (mapv (fn [[sq vb]] [sq (if vb (:value (store-decode store vb)) ::deleted)])
        (v/history (:env store) key)))

(defn gc!
  "Collect versions no live pin can reach. See `konserve-lmdb.versioned/gc!`
   for options; this fills in the current sequence."
  ([store registry] (gc! store registry {}))
  ([^LMDBStore store registry opts]
   (v/gc! (:env store) registry (current-sequence store) opts)))

(defn compact!
  "Copy this store to `path`, omitting free pages. The only way to return space
   to the OS -- `gc!` frees pages for reuse but never shrinks the file."
  [^LMDBStore store ^String path]
  (n/compact-to! (:env store) path))

(defn- store-present? [^String path]
  ;; A failed open can leave a directory and a sparse lock table.
  (let [data (File. path "data.mdb")]
    (and (.isFile data) (pos? (.length data)))))

(defn delete-store
  "Delete a dedicated, offline LMDB directory. Stop all other processes first."
  [^String path]
  (let [dir (File. path)
        root (.toPath dir)
        data (.resolve root "data.mdb")
        lock (.resolve root "lock.mdb")]
    (when-not (Files/notExists root (into-array LinkOption [LinkOption/NOFOLLOW_LINKS]))
      (when (or (Files/isSymbolicLink root)
                (not (store-present? path))
                (not-every? (fn [^File file]
                              (and (contains? #{"data.mdb" "lock.mdb"} (.getName file))
                                   (.isFile file)
                                   (not (Files/isSymbolicLink (.toPath file)))))
                            (or (.listFiles dir) [dir])))
        (throw (ex-info "Expected a dedicated LMDB directory"
                        {:type :konserve-lmdb/unsafe-delete :path path})))
      (n/with-offline-env path
        (fn [env]
          (when-not (= current-format-version
                       (some-> (n/lmdb-get env format-marker-key) boring/decode :format-version))
            (throw (ex-info "Cannot verify the Konserve format of this database"
                            {:type :konserve-lmdb/unsafe-delete :path path}))))
        (fn []
          (Files/deleteIfExists lock)
          (Files/delete data)
          (Files/delete root)
          true)))))

;; =============================================================================
;; Multimethod Registration for konserve.store dispatch
;; =============================================================================

(defn- store-options [config]
  ;; A nil map size or flags must still select the native defaults.
  (into {} (remove (comp nil? val))
        (select-keys config [:map-size :flags :type-handlers :registry
                             :config :default-serializer])))

(defmethod store/-connect-store :lmdb
  [{:keys [path] :as config} opts]
  (async+sync (:sync? opts) *default-sync-translation*
              (go-try-
               ;; Check if store exists
               (when-not (store-present? path)
                 (throw (ex-info (str "LMDB store does not exist at path: " path)
                                 {:path path :config config})))
               (connect-store path (store-options config)))))

(defmethod store/-create-store :lmdb
  [{:keys [path] :as config} opts]
  (async+sync (:sync? opts) *default-sync-translation*
              (go-try-
               ;; Check if store already exists
               (when (.exists (clojure.java.io/file path))
                 (throw (ex-info (str "LMDB store already exists at path: " path)
                                 {:path path :config config})))
               (connect-store path (store-options config)))))

(defmethod store/-store-exists? :lmdb
  [{:keys [path] :as config} opts]
  (async+sync (:sync? opts) *default-sync-translation*
              (go-try-
               (store-present? path))))

(defmethod store/-delete-store :lmdb
  [{:keys [path] :as config} opts]
  (async+sync (:sync? opts) *default-sync-translation*
              (go-try-
               (delete-store path))))

(defmethod store/-release-store :lmdb
  [_config store opts]
  ;; Release and return proper async type
  (release-store store)
  (if (:sync? opts) nil (go-try- nil)))
