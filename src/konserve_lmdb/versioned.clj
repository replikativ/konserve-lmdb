(ns konserve-lmdb.versioned
  "Append-with-versions (mode B) and its garbage collector.

   A store is versioned or not, decided at creation and recorded in the format
   marker. Mode A overwrites in place and is what you get by default; mode B
   appends a new version per write and never overwrites, which buys copy-on-write
   semantics, reads as of a point in the past, and history.

   ## Why the key layout makes this cheap

     mode A   0x2A enc(K) 0x00
     mode B   0x2A enc(K) 0x20 <8B seq> 0x00

   Versions of one key are CONTIGUOUS -- the tag invariant in `keys.clj`
   guarantees nothing sorts between them -- so:

     * the newest version is a reverse scan of the group, limit 1
     * a read as of a pin is the same scan with a lower upper bound
     * history is that scan without a limit
     * GC is a single sequential pass, not a reachability graph

   A mode-A entry has no version slot and sorts below every version, so it reads
   as the OLDEST version of its key. That is why flipping a store from A to B
   needs no migration -- and why GC must range over the slot-less entry too, or
   deleting a group would leave it behind and the deleted key would come back.

   ## Tombstones and bloat

   `delete!` writes a tombstone rather than removing anything, because a pin
   taken before the delete must still see the value. So every write grows the
   store and nothing shrinks it until GC runs. That is inherent to
   copy-on-write, not a flaw -- but it does mean GC is part of the feature
   rather than a later addition, especially since LMDB never returns freed pages
   to the OS.

   The good news is that this GC is far easier than tombstone collection in a
   CRDT. There, you cannot drop a tombstone until you know every replica has
   seen the delete, which needs causal stability and therefore coordination.
   Here there is a SINGLE WRITER and a TOTAL ORDER (the store sequence), so the
   safe point is a local computation: the oldest sequence any live reader might
   still ask for."
  (:require [konserve-lmdb.native :as n]
            [konserve-lmdb.keys :as kk])
  (:import [java.util Arrays]))

(set! *warn-on-reflection* true)

;;; Tombstones

(def ^:private tombstone (byte-array 0))

(defn tombstone?
  "A zero-length value. Unambiguous, because no stored blob can be empty:
   legacy and envelope blobs encode a `{:meta ... :value ...}` map, and a split
   blob is a five-byte header followed by two CBOR items. The envelope
   reasoning is quoted often enough that it is worth saying the split one does
   not depend on it."
  [^bytes vb]
  (or (nil? vb) (zero? (alength vb))))

;;; Pins
;;;
;;; A pin is a sequence number: everything at or below it stays readable until
;;; the pin is released. GC never collects below the minimum live pin.
;;;
;;; SCOPE: this registry is in-process. LMDB stores can be opened by several
;;; processes, and a pin held in another process is invisible here, so a
;;; multi-process deployment must either not run GC or coordinate it out of
;;; band. Making this cross-process means a shared mmap'd table in the manner of
;;; LMDB's own reader lock table; that is deliberately not attempted here rather
;;; than half-done, because a registry that silently misses pins deletes data
;;; under a live reader.

(defrecord Pin [registry id ^long seq expires-at])

(defn pin-registry
  "A registry of live pins.

   `:max-pin-age-ms` bounds how long a pin can hold the watermark. Without it a
   pin leaked on a crash or a non-local exit stalls collection FOREVER, and
   because LMDB never returns space to the OS that is an unrecoverable disk
   commitment rather than a slow leak. With it, an expired pin stops holding the
   watermark AND stops being usable -- see `check-pin!`. Expiring silently while
   still answering reads would serve post-GC state as though it were consistent,
   which is worse than either failure alone."
  ([] (pin-registry {}))
  ([{:keys [max-pin-age-ms]}]
   (atom {:next 0 :live {} :max-age max-pin-age-ms})))

(defn- now-ms ^long [] (System/currentTimeMillis))

(defn ^:no-doc -reserve-pin!
  "Register an UNRESOLVED pin and return its id.

   Reserved before its sequence is known, which closes a TOCTOU that silently
   collected what a pin was about to protect:

     T1  seq := current-sequence           ; 100
     T2  gc! reads an EMPTY registry, watermark = 101
     T1  register(100)                     ; too late
     T2  sweep deletes everything below 101 -- T1's as-of now answers from
         collected state, with no error

   While any pin is unresolved the watermark is 0, so GC collects nothing. That
   is the conservative direction: a concurrent GC does less work rather than
   deleting something a pin is in the middle of claiming."
  [registry]
  (let [max-age (:max-age @registry)
        expires (when max-age (+ (now-ms) (long max-age)))]
    (-> (swap! registry
               (fn [{:keys [next live] :as r}]
                 (assoc r
                        :next (inc next)
                        :live (assoc live next {:seq nil :expires-at expires}))))
        :next dec)))

(defn ^:no-doc -resolve-pin!
  "Attach the now-known sequence to a reserved pin."
  ^Pin [registry id ^long current-seq]
  (let [expires (get-in (swap! registry assoc-in [:live id :seq] current-seq)
                        [:live id :expires-at])]
    (->Pin registry id current-seq expires)))

(defn ^:no-doc -unpin!

  [registry id]
  (swap! registry update :live dissoc id)
  nil)

(defn expired?
  "Has this pin outlived its lease?"
  [{:keys [expires-at]}]
  (boolean (and expires-at (> (now-ms) (long expires-at)))))

(defn check-pin!
  "Throw if `p` has expired. Called by every pinned read, so an expired pin
   FAILS LOUDLY instead of quietly returning state GC may already have
   collected."
  [p]
  (when (and (instance? Pin p) (expired? p))
    (throw (ex-info (str "Pin at sequence " (:seq p) " has expired; GC may "
                         "already have collected what it protected. Take a new "
                         "pin and retry, or raise :max-pin-age-ms.")
                    {:type :konserve-lmdb/pin-expired :sequence (:seq p)})))
  p)

(defn pin-seq
  "The sequence a pin (or a bare number) refers to."
  ^long [p]
  (if (instance? Pin p) (:seq p) (long p)))

(defn watermark
  "The oldest sequence any live, unexpired pin might still read, or
   `current-seq` when none is live.

   NEVER +infinity on an empty registry: a pin taken while GC is running is at
   or above `current-seq`, so bounding by it keeps that pin safe without the
   registry having seen it yet.

   Expired pins are skipped, which is what stops one leaked pin from freezing
   collection permanently."
  ^long [registry ^long current-seq]
  (let [unexpired (->> (vals (:live @registry))
                       (remove #(when-let [e (:expires-at %)]
                                  (> (now-ms) (long e)))))]
    (cond
      ;; A pin reserved but not yet resolved: its sequence is unknown, so the
      ;; only safe watermark is one that collects nothing.
      (some #(nil? (:seq %)) unexpired) 0
      (empty? unexpired) current-seq
      :else (min current-seq (apply min (map :seq unexpired))))))

(defmacro with-pin
  "Hold a pin for the body, binding `sym` to a `Pin`.

   A Pin is accepted anywhere a sequence is, and carries its lease so a pinned
   read can refuse to answer once it has expired. Binding the registry id
   instead reads naturally and is wrong: `(as-of env k pin)` would look up
   version 0 and silently find nothing.

   Use this rather than -pin!/-unpin!, which are marked no-doc for that reason: a pin
   leaked on a non-local exit stalls the watermark, and LMDB never returns space
   to the OS."
  [[sym registry current-seq] & body]
  `(let [reg# ~registry
         id# (-reserve-pin! reg#)]
     (try
       ;; The sequence is obtained AFTER the reservation, so there is no window
       ;; in which GC can see an empty registry and collect underneath.
       (let [~sym (-resolve-pin! reg# id# ~current-seq)]
         ~@body)
       (finally (-unpin! reg# id#)))))

;;; Reads

(defn- group-scan
  "Entries of `k`'s group, newest first, bounded above by `upper`."
  [env k upper limit values?]
  (n/scan-chunk env {:start (kk/group-prefix k)
                     :end upper
                     :limit limit
                     :reverse? true
                     :values? values?}))

(defn latest
  "`[store-key-bytes value-bytes]` for the newest version of `k`, or nil.

   The group bounds do the work the explicit prefix check would otherwise have
   to: `start` is the group prefix and `end` its upper bound, so a key with no
   entries yields an empty scan rather than the previous key's newest version."
  [env k]
  (first (group-scan env k (kk/group-upper-bound k) 1 true)))

(defn latest-in-txn
  "`[store-key-bytes value-bytes]` for the newest entry of `k`'s group, read
   THROUGH `txn` (read or write) rather than a transaction of its own, or nil.

   The newest entry may be a tombstone -- `value-bytes` is then EMPTY -- and may
   be the slot-less mode-A entry, which is where a Direct-API `put` lands.
   Callers that want only a live value check `tombstone?`."
  [txn k]
  (let [prefix (kk/group-prefix k)
        upper (kk/group-upper-bound k)]
    (n/with-cursor [cur txn]
      (n/with-cursor-scope [ar kv dv]
        ;; Seek to just past the group and step back once: the newest version
        ;; is the last entry below `upper`. Same dance as a reverse scan-chunk.
        (let [found (if (n/cursor-get! cur ar kv dv n/MDB_SET_RANGE upper)
                      (n/cursor-get! cur ar kv dv n/MDB_PREV nil)
                      (n/cursor-get! cur ar kv dv n/MDB_LAST nil))]
          (when found
            (let [kb (n/read-mdb-val kv)]
              ;; Below the group prefix means the group is empty and we have
              ;; stepped into the previous key's versions.
              (when (and (>= (n/ubcmp kb prefix) 0)
                         (< (n/ubcmp kb upper) 0))
                [kb (or (n/read-mdb-val dv) tombstone)]))))))))

(defn live-in-txn?
  "Whether `k` has a live -- present, not tombstoned -- newest version, read
   THROUGH `txn` rather than through a transaction of its own.

   `latest` opens its own read transaction, which makes it useless for deciding
   what a write is about to do: between that read and the write, another writer
   can commit, and the write then lands on top of a value the read never saw.
   `-multi-dissoc` did exactly this and reported `false` -- key absent -- for
   keys whose freshly written values its own tombstone then shadowed. Measured
   under contention: 22 of 400.

   Read through the write transaction there is no window. LMDB serialises
   writers, so once the transaction is open nothing else can commit; and
   because it is the WRITE transaction rather than a nested read, it also sees
   the tombstones this same batch has already appended -- so a key listed twice
   in one call reports honestly the second time."
  [txn k]
  (boolean
   (when-let [[_ vb] (latest-in-txn txn k)]
     (not (tombstone? vb)))))

(defn as-of
  "The newest version of `k` at or below `pin`, or nil.

   The bound is `pin-seek-key`, the version key plus a trailing 0x01, so a
   version exactly AT `pin` is included. Bounding by the bare version key would
   implement `newest < pin` while GC protects `newest <= pin`, and GC would then
   collect exactly the version this read wants."
  [env k pin]
  (check-pin! pin)
  (first (group-scan env k (kk/pin-seek-key k (pin-seq pin)) 1 true)))

(defn history
  "Every version of `k`, newest first, as `[sequence value-bytes]`. A tombstone
   appears with a nil value."
  [env k]
  (let [prefix (kk/group-prefix k)]
    (->> (group-scan env k (kk/group-upper-bound k) Integer/MAX_VALUE true)
         (mapv (fn [[kb vb]]
                 [(kk/store-key-seq kb prefix)
                  (when-not (tombstone? vb) vb)])))))

;;; Writes

(defn put-version!
  "Append a new version of `k` inside `txn`. Returns the sequence used."
  [txn k ^bytes value-bytes ^long seq-no]
  (n/put-in-txn txn (kk/versioned-key k seq-no) value-bytes)
  seq-no)

(defn delete!
  "Append a tombstone for `k`.

   Not a real delete: a pin taken before this must still see the value, so the
   entry has to be added rather than removed. GC collects the tombstone and
   everything under it once no live pin can reach them."
  [txn k ^long seq-no]
  (n/put-in-txn txn (kk/versioned-key k seq-no) tombstone)
  seq-no)

;;; GC

(defn- group-of
  "The group prefix of a store key.

   Derived by decoding the key and re-encoding its prefix, NOT by scanning for
   the first 0x00 or 0x20. Scanning is wrong: a long's eight body bytes can
   contain either -- enc(1) is 24 80 00 00 00 00 00 00 01 -- so a byte scan
   truncates mid-value and merges unrelated groups. GC is not a hot path;
   correctness wins over the scan."
  ^bytes [^bytes kb]
  (kk/group-prefix (kk/store-key->user-key kb)))

(defn- group-verdict
  "What to collect from one key's version group, given watermark `w`.

   Returns `{:victims [...] :whole-group? bool :newest key-bytes}`.

   The rule, and each clause is a defect that showed up when it was missing:

     * Delete every version strictly older than the newest version <= w. A live
       pin is at or above w, so the version it reads is at or after that anchor.
     * NO version <= w means delete NOTHING. Falling back to `keep the newest`
       would let a pin below every version see a value where it correctly saw
       absence -- a phantom read, not a stale one.
     * If the newest version overall is a tombstone at or below w, the whole
       group goes INCLUDING the slot-less mode-A entry. Scoping the delete to
       the version prefix would leave that entry behind and the deleted key
       would rise from the dead holding its pre-migration value."
  [entries ^long w]
  (let [entries (vec entries)
        newest (peek entries)
        anchor-idx (loop [i (dec (count entries))]
                     (cond
                       (neg? i) nil
                       (let [sq (second (nth entries i))]
                         (or (nil? sq) (<= (long sq) w))) i
                       :else (recur (dec i))))
        base {:newest (first newest)}]
    (cond
      (nil? anchor-idx) (assoc base :victims [] :whole-group? false)

      ;; `(nth newest 2)` is ALREADY the tombstone verdict -- see `entry-seq`,
      ;; which computes it inside the read transaction rather than copying the
      ;; value out so this line can ask about its length.
      (and (nth newest 2)
           (let [sq (second newest)] (and sq (<= (long sq) w))))
      (assoc base :victims (mapv first entries) :whole-group? true)

      :else (assoc base :victims (mapv first (subvec entries 0 anchor-idx))
                   :whole-group? false))))

(defn- entry-seq
  "Lazy [key-bytes seq-or-nil tombstone? group-prefix] over `[start,end)`,
   skipping the reserved space. Read transactions only.

   THE VALUE IS NEVER COPIED OUT. The mark pass asks exactly one question about
   a value -- is it a tombstone, which is to say is it empty -- and that is a
   length, not a document. This used to scan `:values? true` without a row-fn,
   so a GC mark over a store of 32 KB documents copied every one of them out of
   LMDB's mapping to check a length. The row-fn answers inside the transaction
   and only the boolean escapes.

   `scan-chunk` still needs `:values? true`: that is what makes it look at the
   value slot at all, and the row-fn is what stops it copying."
  [env start end chunk-size]
  (lazy-seq
   (let [batch (n/scan-chunk env {:start start :end end :limit chunk-size
                                  :values? true
                                  :row-fn (fn [_kb src]
                                            ;; `val-source` yields nil for a
                                            ;; zero-length value, but say it
                                            ;; both ways rather than rest on
                                            ;; that: this IS the tombstone test.
                                            (or (nil? src)
                                                (zero? (.size ^org.replikativ.boring.ByteSource src))))})
         decoded (->> batch
                      ;; Reserved keys are dropped BEFORE `group-of`, which
                      ;; decodes -- `store-key->user-key` throws on one.
                      (remove (fn [[^bytes kb _]]
                                (= 0xFF (bit-and (aget kb 0) 0xff))))
                      (map (fn [[^bytes kb tomb?]]
                             (let [gp (group-of kb)]
                               [kb (kk/store-key-seq kb gp) tomb? (vec gp)]))))]
     (cond
       (empty? batch) nil
       (< (count batch) chunk-size) decoded
       :else (concat decoded
                     (entry-seq env (n/key-successor (first (peek batch)))
                                end chunk-size))))))

(defn- mark-range
  "Victim groups in `[start,end)`, computed in READ transactions only.

   Nothing is written here, so marking never blocks the writer -- which is the
   whole point of separating it from the sweep. Groups are found with one
   partition-by, since versions of a key are contiguous."
  [env start end w chunk-size]
  (->> (entry-seq env start end chunk-size)
       (partition-by peek)
       (map (fn [group] (group-verdict (mapv #(subvec % 0 3) group) (long w))))
       (remove #(empty? (:victims %)))
       doall))

(defn- split-points
  "`n`-1 byte bounds that divide the keyspace into roughly equal ranges,
   SNAPPED TO GROUP BOUNDARIES.

   Snapping is not cosmetic: if a version group straddled two ranges, each half
   would compute its verdict from half the versions and both would be wrong.
   Sampled with a keys-only scan, so it reads no value pages."
  [env ^long n chunk-size]
  (when (> n 1)
    (let [all (loop [s nil acc []]
                (let [batch (n/scan-chunk env {:start s :end nil :limit chunk-size
                                               :values? false})]
                  (if (or (empty? batch) (< (count batch) chunk-size))
                    (into acc (map first) batch)
                    (recur (n/key-successor (first (peek batch)))
                           (into acc (map first) batch)))))
          usable (remove #(= 0xFF (bit-and (aget ^bytes % 0) 0xff)) all)
          step (quot (count usable) n)]
      (when (pos? step)
        (->> (range 1 n)
             (map #(nth usable (* % step) nil))
             (remove nil?)
             ;; snap past the whole group, so no group spans a boundary
             (map #(kk/group-upper-bound (kk/store-key->user-key %)))
             distinct
             vec)))))

(defn gc!
  "Collect versions no live pin can reach. Returns
   `{:scanned n :collected n :skipped n}`.

   MARK AND SWEEP ARE SEPARATE, and that is what keeps the pause small. The
   mark runs entirely in read transactions -- it never blocks the writer -- and
   with `:parallelism` it is split across key ranges and marked concurrently,
   which the ordered keyspace makes possible. Only the sweep takes the write
   lock, in short batched transactions rather than one long one.

   Options:
     :parallelism -- mark threads (default 1)
     :batch-size  -- deletions per write transaction (default 1000)
     :cutoff      -- stop after collecting about this many entries, so a first
                     GC over a badly bloated store can be run in bounded slices
                     rather than one enormous pass
     :chunk-size  -- entries per read transaction while marking

   THE SWEEP RE-CHECKS BEFORE DELETING A WHOLE GROUP. A group's verdict is
   computed in the mark and executed later, with the single writer running in
   between: a group judged fully tombstoned can have a new version committed
   before the delete lands, and deleting it then would destroy a committed
   write. Groups whose newest key moved are skipped and reported in `:skipped`.
   Partial deletions need no such check -- removing versions strictly older than
   the anchor stays correct however many newer ones appear.

   Deletions are applied by key, never at the cursor: `mdb_cursor_del` positions
   so a following MDB_NEXT SKIPS an entry, which would leave every other stale
   version behind and make each pass halve the garbage instead of converging."
  ([env registry current-seq] (gc! env registry current-seq {}))
  ([env registry ^long current-seq
    {:keys [parallelism batch-size cutoff chunk-size]
     :or {parallelism 1 batch-size 1000 chunk-size 512}}]
   (let [w (watermark registry current-seq)
         bounds (split-points env parallelism chunk-size)
         ranges (if (seq bounds)
                  (map vector (cons nil bounds) (concat bounds [nil]))
                  [[nil nil]])
         marked (if (> (count ranges) 1)
                  (apply concat (pmap (fn [[a b]] (mark-range env a b w chunk-size))
                                      ranges))
                  (mark-range env nil nil w chunk-size))
         marked (remove #(empty? (:victims %)) marked)
         marked (if cutoff
                  (loop [gs marked acc [] n 0]
                    (if (or (empty? gs) (>= n (long cutoff)))
                      acc
                      (recur (rest gs) (conj acc (first gs))
                             (+ n (count (:victims (first gs)))))))
                  marked)
         scanned (reduce + 0 (map #(count (:victims %)) marked))]
     (loop [gs marked collected 0 skipped 0]
       (if (empty? gs)
         {:scanned scanned :collected collected :skipped skipped}
         (let [batch (loop [gs gs acc [] n 0]
                       (if (or (empty? gs) (>= n (long batch-size)))
                         [acc gs]
                         (recur (rest gs) (conj acc (first gs))
                                (+ n (count (:victims (first gs)))))))
               [todo remaining] batch
               [c sk]
               (n/with-write-txn [txn env]
                 (reduce (fn [[c sk] {:keys [victims whole-group? newest]}]
                           (if (and whole-group?
                                    (not (java.util.Arrays/equals
                                          ^bytes newest
                                          ^bytes (first (first (n/scan-chunk
                                                                env {:start newest
                                                                     :end nil :limit 1
                                                                     :values? false}))))))
                             ;; a newer version arrived after the mark
                             [c (inc sk)]
                             (do (doseq [^bytes kb victims] (n/del-in-txn txn kb))
                                 [(+ c (count victims)) sk])))
                         [0 0] todo))]
           (recur remaining (+ collected (long c)) (+ skipped (long sk)))))))))
