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
  "A zero-length value. Unambiguous: no boring or legacy blob is empty, since
   both always encode a `{:meta ... :value ...}` map."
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

(defn pin-registry [] (atom {:next 0 :live (sorted-map)}))

(defn pin!
  "Take a pin at the store's current sequence. Release it with `unpin!`.

   The sequence is read and the pin registered under ONE swap, not two steps.
   Between reading a sequence and registering it, GC could run, see an empty
   registry, and collect exactly the versions the pin was about to protect."
  [registry ^long current-seq]
  (let [id (:next (swap! registry
                         (fn [{:keys [next live]}]
                           {:next (inc next)
                            :live (assoc live next current-seq)})))]
    (dec id)))

(defn unpin! [registry id]
  (swap! registry update :live dissoc id)
  nil)

(defn watermark
  "The oldest sequence any live pin might still read, or `current-seq` when no
   pin is live.

   NEVER +infinity when the registry is empty: a pin taken while GC is running
   is at or above `current-seq`, so bounding by it keeps that pin safe without
   needing the registry to have seen it yet."
  ^long [registry ^long current-seq]
  (let [live (:live @registry)]
    (if (empty? live) current-seq (min current-seq (apply min (vals live))))))

(defmacro with-pin
  "Hold a pin for the body, binding `sym` to the pinned SEQUENCE.

   The sequence is what you pass to `as-of`, so that is what this binds; the
   registry id used to release it stays internal. Binding the id instead reads
   naturally and is wrong -- `(as-of env k pin)` would then look up version 0
   and silently find nothing, which is how this was originally written.

   Use this rather than pin!/unpin! by hand: a pin leaked on a non-local exit
   stalls the watermark permanently, and since LMDB never returns space to the
   OS, that is an unrecoverable disk commitment rather than a slow leak."
  [[sym registry current-seq] & body]
  `(let [reg# ~registry
         ~sym ~current-seq
         id# (pin! reg# ~sym)]
     (try ~@body (finally (unpin! reg# id#)))))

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

(defn as-of
  "The newest version of `k` at or below `pin`, or nil.

   The bound is `pin-seek-key`, the version key plus a trailing 0x01, so a
   version exactly AT `pin` is included. Bounding by the bare version key would
   implement `newest < pin` while GC protects `newest <= pin`, and GC would then
   collect exactly the version this read wants."
  [env k ^long pin]
  (first (group-scan env k (kk/pin-seek-key k pin) 1 true)))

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

(defn- collectable
  "Store keys to delete from one key's version group, given watermark `w`.

   The rule, and each clause is a defect that showed up when it was missing:

     * Delete every version strictly older than the newest version <= w. A live
       pin is at or above w, so the version it reads is at or after that anchor.
     * NO version <= w means delete NOTHING. Falling back to 'keep the newest'
       would let a pin below every version see a value where it correctly saw
       absence -- a phantom read, not a stale one.
     * If the newest version overall is a tombstone at or below w, the whole
       group goes INCLUDING the slot-less mode-A entry. Scoping the delete to
       the version prefix would leave that entry behind and the deleted key
       would rise from the dead holding its pre-migration value."
  [entries ^long w]
  (let [;; entries are [store-key seq-or-nil value] oldest first; nil seq is the
        ;; mode-A entry, which sorts first and is version -infinity
        newest (peek entries)
        anchor-idx (loop [i (dec (count entries))]
                     (cond
                       (neg? i) nil
                       (let [s (second (nth entries i))]
                         (or (nil? s) (<= (long s) w))) i
                       :else (recur (dec i))))]
    (cond
      (nil? anchor-idx) []
      (and (tombstone? (nth newest 2))
           (let [s (second newest)] (and s (<= (long s) w))))
      (mapv first entries)
      :else (mapv first (subvec (vec entries) 0 anchor-idx)))))

(defn gc!
  "Collect versions no live pin can reach. Returns `{:scanned n :collected n}`.

   ONE WRITE TRANSACTION, reading and deleting inside it. That costs the writer
   for the duration, and is deliberate: batching would read a group's verdict in
   one transaction and execute it in another, with the single writer running in
   between, so a group judged 'fully collectable' could have a new version
   committed before the delete landed and that committed write would be
   destroyed. Re-reading inside the deleting transaction is the alternative, and
   for a sweep that is already sequential it is simpler to hold the one
   transaction.

   Deletes are collected during the cursor walk and applied after it, rather
   than deleting at the cursor: `mdb_cursor_del` leaves the cursor positioned so
   that a following MDB_NEXT can SKIP an entry, which would leave every other
   stale version behind and make GC halve the garbage per pass instead of
   converging."
  [env registry ^long current-seq]
  (let [w (watermark registry current-seq)]
    (n/with-write-txn [txn env]
      (let [victims
            (n/with-cursor [cur txn]
              (n/with-cursor-scope [ar kv dv]
                (loop [ok (n/cursor-get! cur ar kv dv n/MDB_FIRST nil)
                       group nil
                       entries []
                       victims []
                       scanned 0]
                  (let [kb (when ok (n/read-mdb-val kv))]
                    (if (or (not ok)
                            ;; the reserved 0xFF space is not user data
                            (= 0xFF (bit-and (aget ^bytes kb 0) 0xff)))
                      {:victims (into victims (collectable entries w))
                       :scanned scanned}
                      (let [g (vec (group-of kb))
                            vb (n/read-mdb-val dv)
                            entry [kb (kk/store-key-seq kb (byte-array g)) vb]]
                        (if (= g group)
                          (recur (n/cursor-get! cur ar kv dv n/MDB_NEXT nil)
                                 group (conj entries entry) victims (inc scanned))
                          (recur (n/cursor-get! cur ar kv dv n/MDB_NEXT nil)
                                 g [entry]
                                 (into victims (collectable entries w))
                                 (inc scanned)))))))))]
        (doseq [^bytes kb (:victims victims)]
          (n/del-in-txn txn kb))
        {:scanned (:scanned victims) :collected (count (:victims victims))}))))
