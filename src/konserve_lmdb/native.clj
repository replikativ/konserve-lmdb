(ns konserve-lmdb.native
  "Native LMDB bindings via coffi (Project Panama FFI).

   Provides zero-copy access to LMDB's memory-mapped storage.

   Two API styles:
   1. Simple API (lmdb-get, lmdb-put) - copies data, easy to use
   2. Zero-copy API (with-read-txn, get-segment) - no copies, requires txn management"
  (:require [coffi.mem :as mem]
            [coffi.ffi :as ffi])
  (:import [java.lang.foreign MemorySegment ValueLayout Arena]
           [java.nio ByteBuffer ByteOrder]
           [java.util.concurrent ConcurrentLinkedDeque]
           [java.util.concurrent.atomic AtomicBoolean AtomicLong]
           [java.util.concurrent.locks LockSupport]))

(set! *warn-on-reflection* true)

;;; Library loading

(def ^:private common-lib-paths
  "Common paths where liblmdb might be installed."
  [;; Linux x86_64
   "/usr/lib/x86_64-linux-gnu/liblmdb.so.0"
   "/usr/lib/x86_64-linux-gnu/liblmdb.so"
   ;; Linux aarch64
   "/usr/lib/aarch64-linux-gnu/liblmdb.so.0"
   "/usr/lib/aarch64-linux-gnu/liblmdb.so"
   ;; Generic Linux
   "/usr/lib/liblmdb.so"
   "/usr/local/lib/liblmdb.so"
   ;; macOS Homebrew
   "/opt/homebrew/lib/liblmdb.dylib"
   "/usr/local/lib/liblmdb.dylib"])

(defn- find-lib-path
  "Find liblmdb library path. Tries in order:
   1. System property konserve.lmdb.lib
   2. Environment variable KONSERVE_LMDB_LIB
   3. Common system paths
   4. System library 'lmdb' (lets OS find it)"
  []
  (or (System/getProperty "konserve.lmdb.lib")
      (System/getenv "KONSERVE_LMDB_LIB")
      (first (filter #(.exists (java.io.File. ^String %)) common-lib-paths))
      "lmdb"))

(defonce ^:private load-lib!
  (try
    (ffi/load-library (find-lib-path))
    (catch UnsatisfiedLinkError e
      (throw (ex-info "Failed to load liblmdb. Install liblmdb-dev or set KONSERVE_LMDB_LIB environment variable."
                      {:tried (find-lib-path)} e)))))

;;; Constants

(def ^:const MDB_CREATE    0x40000)
(def ^:const MDB_RDONLY    0x20000)
(def ^:const MDB_NOSUBDIR  0x4000)
(def ^:const MDB_NOSYNC    0x10000)
(def ^:const MDB_WRITEMAP  0x80000)   ; Use writeable mmap - faster but less safe
(def ^:const MDB_MAPASYNC  0x100000)  ; Async flushes with WRITEMAP
(def ^:const MDB_NOTLS     0x200000)  ; Don't use thread-local storage
(def ^:const MDB_NOLOCK    0x400000)  ; No lock table: caller serialises writers
(def ^:const MDB_NORDAHEAD 0x800000)  ; Don't use read-ahead - reduces memory pressure
(def ^:const MDB_NOTFOUND  -30798)
(def ^:const MDB_CP_COMPACT 0x01)  ; omit free pages when copying

;;; Struct definitions

(def MDB_val
  "MDB_val struct: { size_t mv_size; void *mv_data; }"
  [::mem/struct [[:mv_size ::mem/long]
                 [:mv_data ::mem/pointer]]])

;;; FFI function definitions

;; Environment
(ffi/defcfn mdb-env-create
  "Create an LMDB environment handle."
  mdb_env_create [::mem/pointer] ::mem/int)

(ffi/defcfn mdb-env-open
  "Open an environment handle."
  mdb_env_open [::mem/pointer ::mem/c-string ::mem/int ::mem/int] ::mem/int)

(ffi/defcfn mdb-env-close
  "Close the environment and release resources."
  mdb_env_close [::mem/pointer] ::mem/void)

(ffi/defcfn mdb-env-set-mapsize
  "Set the size of the memory map."
  mdb_env_set_mapsize [::mem/pointer ::mem/long] ::mem/int)

(ffi/defcfn mdb-env-set-maxdbs
  "Set the maximum number of named databases."
  mdb_env_set_maxdbs [::mem/pointer ::mem/int] ::mem/int)

(ffi/defcfn mdb-env-copy2
  "Copy an environment to the specified path, with options."
  mdb_env_copy2 [::mem/pointer ::mem/c-string ::mem/int] ::mem/int)

(ffi/defcfn mdb-env-sync
  "Flush data buffers to disk."
  mdb_env_sync [::mem/pointer ::mem/int] ::mem/int)

;; Transactions
(ffi/defcfn mdb-txn-begin
  "Create a transaction for use with the environment."
  mdb_txn_begin [::mem/pointer ::mem/pointer ::mem/int ::mem/pointer] ::mem/int)

(ffi/defcfn mdb-txn-commit
  "Commit all operations and close the transaction."
  mdb_txn_commit [::mem/pointer] ::mem/int)

(ffi/defcfn mdb-txn-abort
  "Abandon all operations and close the transaction."
  mdb_txn_abort [::mem/pointer] ::mem/void)

;; Database
(ffi/defcfn mdb-dbi-open
  "Open a database in the environment."
  mdb_dbi_open [::mem/pointer ::mem/c-string ::mem/int ::mem/pointer] ::mem/int)

;; Data operations
(ffi/defcfn mdb-get
  "Get items from a database."
  mdb_get [::mem/pointer ::mem/int ::mem/pointer ::mem/pointer] ::mem/int)

(ffi/defcfn mdb-put
  "Store items into a database."
  mdb_put [::mem/pointer ::mem/int ::mem/pointer ::mem/pointer ::mem/int] ::mem/int)

(ffi/defcfn mdb-del
  "Delete items from a database."
  mdb_del [::mem/pointer ::mem/int ::mem/pointer ::mem/pointer] ::mem/int)

;; Cursor operations
(ffi/defcfn mdb-cursor-open
  "Create a cursor handle."
  mdb_cursor_open [::mem/pointer ::mem/int ::mem/pointer] ::mem/int)

(ffi/defcfn mdb-cursor-close
  "Close a cursor handle."
  mdb_cursor_close [::mem/pointer] ::mem/void)

(ffi/defcfn mdb-cursor-get
  "Retrieve by cursor."
  mdb_cursor_get [::mem/pointer ::mem/pointer ::mem/pointer ::mem/int] ::mem/int)

(ffi/defcfn mdb-cursor-put
  "Store by cursor."
  mdb_cursor_put [::mem/pointer ::mem/pointer ::mem/pointer ::mem/int] ::mem/int)

(ffi/defcfn mdb-cursor-del
  "Delete current key/data pair.

   NOTE: after a delete the cursor is left in a position from which a following
   `MDB_NEXT` can SKIP an entry. Use `MDB_GET_CURRENT` to establish position
   before stepping, or a delete-then-step sweep silently leaves every other
   entry behind."
  mdb_cursor_del [::mem/pointer ::mem/int] ::mem/int)

;; Cursor ops. Values are the MDB_cursor_op enum from lmdb.h; the enum is
;; positional, so these must stay in sync with the header rather than be
;; guessed.
(def ^:const MDB_FIRST       0)
(def ^:const MDB_GET_CURRENT 4)
(def ^:const MDB_LAST        6)
(def ^:const MDB_NEXT        8)
(def ^:const MDB_PREV       12)
(def ^:const MDB_SET_KEY    16)
(def ^:const MDB_SET_RANGE  17)

;; Error handling
(ffi/defcfn mdb-strerror
  "Return a string describing a given error code."
  mdb_strerror [::mem/int] ::mem/c-string)

;;; Helper functions

(defn make-mdb-val
  "Create an MDB_val struct from bytes."
  [arena ^bytes data]
  (let [seg (mem/alloc-instance MDB_val arena)
        len (alength data)
        data-seg (mem/alloc len arena)]
    (mem/write-bytes data-seg len data)
    (mem/write-long seg 0 len)
    (mem/write-address seg 8 data-seg)
    seg))

(defn fill-mdb-val
  "Fill an existing MDB_val struct with data. Allocates data segment from arena."
  [arena mdb-val-seg ^bytes data]
  (let [len (alength data)
        data-seg (mem/alloc len arena)]
    (mem/write-bytes data-seg len data)
    (mem/write-long mdb-val-seg 0 len)
    (mem/write-address mdb-val-seg 8 data-seg)
    mdb-val-seg))

(defn read-mdb-val
  "Read bytes from an MDB_val struct. Returns byte array or nil.
   Note: This copies data. For zero-copy, use read-mdb-val-segment."
  [mdb-val-seg]
  (let [size (mem/read-long mdb-val-seg 0)]
    (when (pos? size)
      (let [addr (mem/read-long mdb-val-seg 8)
            ^MemorySegment seg (.reinterpret (MemorySegment/ofAddress addr) size)]
        (.toArray seg ValueLayout/JAVA_BYTE)))))

(defn read-mdb-val-segment
  "Read MemorySegment from MDB_val struct. Returns [size segment] or nil.

   ZERO-COPY: the segment points directly into LMDB's mmap.

   Pass `arena` to BIND THE SEGMENT'S LIFETIME to it. A segment -- or a
   ByteBuffer derived from it -- used after that arena closes then raises
   IllegalStateException. Without it the segment is GLOBAL SCOPE, always alive
   as far as FFM is concerned, so an escape past the transaction is a SIGSEGV or
   silent garbage rather than a catchable error.

   Measured to cost nothing on the paths that matter: a full boring decode over
   a 258 B blob was 1924 ns scoped against 2151 ns global, and over 6 KB 19.6 us
   against 20.7 us -- scoped marginally faster, i.e. within noise either way.
   Only a bare single-byte .get showed the check at all (6.3 -> 9.6 ns), and no
   bulk path does that."
  ([mdb-val-seg] (read-mdb-val-segment mdb-val-seg nil))
  ([mdb-val-seg arena]
   (let [size (mem/read-long mdb-val-seg 0)]
     (when (pos? size)
       (let [addr (mem/read-long mdb-val-seg 8)
             base (MemorySegment/ofAddress addr)
             ^MemorySegment seg (if arena
                                  (.reinterpret base size ^Arena arena nil)
                                  (.reinterpret base size))]
         [size seg])))))

(defn mdb-val-size
  "The length of the value at an MDB_val, without touching its bytes."
  ^long [mdb-val-seg]
  (mem/read-long mdb-val-seg 0))

(def ^:private ^MemorySegment all-memory
  "One unbounded segment over the whole address space, used as a base for
   address-offset copies.

   `MemorySegment/ofAddress` followed by `.reinterpret` allocates TWO segment
   objects, and per row that is the largest single cost in a fold -- 0.342
   us/row against 0.148 for the same lookup without them. This is allocated
   once instead.

   IT IS NOT AS SAFE AS THE FORM IT REPLACES, and the earlier claim here that
   it was is wrong. Both trust the ADDRESS equally -- `reinterpret` is an
   unsafe assertion, not a check. They differ on the LENGTH: the per-row form
   re-established a bound of exactly `size` on every row, so a read past it
   raised IndexOutOfBoundsException; this one bounds nothing, and the same read
   is a SIGSEGV that takes the JVM with it. Verified both ways.

   That is acceptable HERE, and only because both call sites carry their own
   explicit bound -- `copy-mdb-val!` checks `size` against the destination and
   `ubcmp-mdb-val` reads at most `min(size, probe-length)` bytes. A new caller
   must bring its own bound; there is no longer one to inherit."
  (.reinterpret (MemorySegment/ofAddress 0) Long/MAX_VALUE))

(defn ubcmp-mdb-val
  "Compare an MDB_val's bytes against `b`, unsigned, WITHOUT copying them.

   `ubcmp` needs a byte array, so testing a scanned key against a range bound
   meant allocating one per row -- for a test that usually fails on the first
   byte and whose result is a single comparison. A fold that does not otherwise
   want the key never has to materialise it now."
  ^long [mdb-val-seg ^bytes b]
  (let [size (mem/read-long mdb-val-seg 0)
        adr (mem/read-long mdb-val-seg 8)
        bn (alength b)
        n (min size bn)]
    ;; GUARD THE NON-POSITIVE SIZE, which every other reader here carries and
    ;; this one had lost. With a negative size `n` is negative, `(= i n)` never
    ;; fires, and the loop walks forward from `adr` with no segment bound --
    ;; `all-memory` has none to give. Unreachable today, since this is only ever
    ;; applied to a cursor's key slot and an LMDB key is never empty, but the
    ;; old per-row `reinterpret` refused a negative size before reading a byte
    ;; and that protection should not silently disappear.
    (if-not (pos? size)
      (Long/compare size bn)
      (loop [i 0]
        (if (= i n)
          (Long/compare size bn)
          (let [x (bit-and (.get all-memory ValueLayout/JAVA_BYTE (+ adr i)) 0xff)
                y (bit-and (aget b i) 0xff)]
            (if (= x y)
              (recur (inc i))
              (Long/compare x y))))))))

(defn copy-mdb-val!
  "Copy an MDB_val's bytes into `dst` at offset 0. Returns the length.

   The third option beside `read-mdb-val` (a fresh array per row) and
   `read-mdb-val-segment` (no copy, but a MemorySegment and a vector per row).
   A fold over millions of rows wants NEITHER: one buffer, reused, and no
   allocation at all in the loop -- boring's Reader has a byte[] fast path that
   skips its ByteSource interface entirely, which is worth 14-50% on the
   accessors.

   Refuses rather than truncating when `dst` is too small: a silently short
   copy would hand the reader a valid prefix of a larger document, which is the
   shape of bug that decodes successfully into the wrong value. Callers check
   `mdb-val-size` first and take the segment path above the threshold."
  ^long [mdb-val-seg ^bytes dst]
  (let [size (mem/read-long mdb-val-seg 0)]
    (if-not (pos? size)
      0
      (do
        (when (> size (alength dst))
          (throw (ex-info (str "value of " size " bytes does not fit a buffer of "
                               (alength dst))
                          {:type :konserve-lmdb/buffer-too-small
                           :size size :capacity (alength dst)})))
        (MemorySegment/copy all-memory ValueLayout/JAVA_BYTE
                            (mem/read-long mdb-val-seg 8) dst 0 (int size))
        size))))

(defn segment->byte-buffer
  "Wrap a MemorySegment as a read-only ByteBuffer. Zero-copy.
   The ByteBuffer shares memory with the segment."
  ^ByteBuffer [^MemorySegment seg ^long size]
  (-> (.asByteBuffer seg)
      (.order ByteOrder/BIG_ENDIAN)
      (.limit (int size))
      (.asReadOnlyBuffer)))

(defn check-rc
  "Check return code, throw on error."
  [rc context]
  (when-not (zero? rc)
    (throw (ex-info (str context ": " (mdb-strerror rc))
                    {:rc rc :context context})))
  rc)

;;; High-level API

;; LMDBEnv includes per-env pools to avoid cross-env use-after-free issues.
;; When an env is closed, its pools become unreachable and GC'd together.
;;
;; `closed?` + `rw-lock` make close SAFE against in-flight work. `mdb_env_close` munmaps the
;; data file and frees the MDB_env; LMDB's own docs are blunt about it:
;;
;;   "All transactions, databases, and cursors must already be closed before calling this
;;    function. Attempts to use any such handles after calling this function will cause a
;;    SIGSEGV."
;;
;; A caller cannot honour that on our behalf: konserve's tiered read-through warm is
;; deliberately fire-and-forget, so writes are still in flight when the store is released. So
;; the env enforces it — every native op holds the READ lock for the whole call, and close takes
;; the WRITE lock, which cannot be granted until the last op has finished. (Measured before this
;; existed: a single store with unawaited async writes, closed once, SIGSEGV'd 5/5 in
;; mdb_txn_commit; awaiting the writes first, 0/5.)
;;
;; Deliberately a counter and a flag, NOT a lock. This is the hot path of every LMDB call, and a
;; fair ReentrantReadWriteLock costs ~30% of konserve-level throughput (measured) because it
;; queues every acquisition. Two atomics cost nothing against a native transaction.
(defrecord LMDBEnv [env-ptr dbi arena mdb-val-pool ptr-pool closed? in-flight])

(def ^:const +pool-max-size+ 64)

(defn env-closed?
  "Has this env been closed? Ops on a closed env throw rather than call into freed memory."
  [{:keys [^AtomicBoolean closed?]}]
  (and closed? (.get closed?)))

(defmacro with-env-op
  "Run `body` against a LIVE env, counted as in-flight for its whole duration.

   `close-env` flips `closed?` and then waits for `in-flight` to reach zero before it calls
   `mdb_env_close`, so the mapping cannot be torn down while an op is inside `mdb_txn_commit` —
   that use-after-munmap is what SIGSEGVs the JVM. An op arriving after close throws instead of
   dereferencing a freed `MDB_env`.

   The flag is re-read AFTER the increment, and that ordering is the whole correctness argument:

     * If we increment before close reads the counter, close sees us and waits. Safe.
     * If close reads zero and proceeds to free the env, then it must already have set `closed?`
       (it sets the flag BEFORE draining) — so our re-read sees `true` and we throw without ever
       touching the env. Safe.

   Both writes are atomic, so one of those two orderings always holds; the pair cannot slip past
   each other. The cost of the conservative case is a spurious exception on an env that is being
   closed anyway.

   Hold this across the WHOLE transaction (begin → commit/abort), never just the begin."
  [env & body]
  `(let [env# ~env
         ^AtomicBoolean closed# (:closed? env#)
         ^AtomicLong in-flight# (:in-flight env#)]
     (when (.get closed#)
       (throw (ex-info "LMDB environment is closed" {:type :konserve-lmdb/env-closed})))
     (.incrementAndGet in-flight#)
     (try
       ;; re-check AFTER announcing ourselves — see the ordering argument above
       (when (.get closed#)
         (throw (ex-info "LMDB environment is closed" {:type :konserve-lmdb/env-closed})))
       ~@body
       (finally
         (.decrementAndGet in-flight#)))))

(defn- get-pooled-mdb-val
  "Get an MDB_val struct from env's pool or allocate new."
  [{:keys [arena ^ConcurrentLinkedDeque mdb-val-pool]}]
  (or (.poll mdb-val-pool)
      (mem/alloc-instance MDB_val arena)))

(defn- return-pooled-mdb-val
  "Return MDB_val to env's pool if not full."
  [{:keys [^ConcurrentLinkedDeque mdb-val-pool]} mdb-val]
  (when (< (.size mdb-val-pool) +pool-max-size+)
    (.offer mdb-val-pool mdb-val)))

(defn- get-pooled-ptr
  "Get a pointer holder from env's pool or allocate new."
  [{:keys [arena ^ConcurrentLinkedDeque ptr-pool]}]
  (or (.poll ptr-pool)
      (mem/alloc-instance ::mem/pointer arena)))

(defn- return-pooled-ptr
  "Return pointer to env's pool if not full."
  [{:keys [^ConcurrentLinkedDeque ptr-pool]} ptr]
  (when (< (.size ptr-pool) +pool-max-size+)
    (.offer ptr-pool ptr)))

;;; Read Transaction for Zero-Copy Access

(defmacro with-pooled-ptr
  "Bind `sym` to a pooled pointer holder, returning it on the way out."
  [[sym env] & body]
  (let [e (gensym "env")]
    `(let [~e ~env
           ~sym (get-pooled-ptr ~e)]
       (try ~@body (finally (return-pooled-ptr ~e ~sym))))))

(defmacro with-pooled-vals
  "Bind each symbol in `syms` to a pooled MDB_val, returning them all to the
   pool on the way out, exception or not.

   Returning on the happy path only is a real leak rather than a missed
   recycle: the pool draws from the env's SHARED arena, which is never freed, so
   an object not returned is permanently allocated and the next call grows the
   arena again. `put-in-txn` failing on MDB_MAP_FULL is a steady state until the
   map size is raised, which made that a tight leak loop."
  [env syms & body]
  (let [e (gensym "env")]
    `(let [~e ~env
           ~@(mapcat (fn [sym] [sym `(get-pooled-mdb-val ~e)]) syms)]
       (try
         ~@body
         (finally
           ~@(map (fn [sym] `(return-pooled-mdb-val ~e ~sym)) syms))))))

(defrecord ReadTxn [env txn-ptr arena])

(defn begin-read-txn
  "Begin a read-only transaction. Returns ReadTxn.
   Use with get-segment for zero-copy reads.
   MUST call end-read-txn when done!"
  ^ReadTxn [{:keys [env-ptr] :as env}]
  (with-pooled-ptr [holder env]
    (check-rc (mdb-txn-begin env-ptr nil MDB_RDONLY holder) "mdb_txn_begin")
    (->ReadTxn env (mem/read-address holder 0) (Arena/ofConfined))))

(defn end-read-txn
  "End a read transaction. Must be called after begin-read-txn.

   Closing the txn arena AFTER the abort invalidates every zero-copy segment
   handed out during the transaction, so a retained one raises
   IllegalStateException instead of reading unmapped pages."
  [{:keys [txn-ptr ^Arena arena]}]
  (try
    (mdb-txn-abort txn-ptr)
    (finally (when arena (.close arena)))))

(defmacro with-read-txn
  "Execute body with a read transaction. Zero-copy segments are valid within body.

   The env read lock spans the WHOLE transaction -- begin through abort -- not
   just the body. Holding it only for part of the transaction is worse than not
   holding it at all: the in-flight count drops back to zero while the read txn
   is still open, so `close-env` sees zero, munmaps, and both `mdb_txn_begin`
   and `mdb_txn_abort` then dereference a freed MDB_env. That is a SIGSEGV, not
   an exception. (This macro previously did not take the lock, and a nested
   `with-env-op` inside `with-cursor` created exactly that hole.)

   Usage:
     (with-read-txn [txn env]
       (when-let [[size seg] (get-segment txn key-bytes)]
         (let [buf (segment->byte-buffer seg size)]
           (decode-from-buffer buf))))"
  [[txn-sym env] & body]
  `(with-env-op ~env
     (let [~txn-sym (begin-read-txn ~env)]
       (try
         ~@body
         (finally
           (end-read-txn ~txn-sym))))))

(defn get-segment
  "Get value as MemorySegment within a read transaction. Zero-copy.
   Returns [size segment] or nil if not found.
   WARNING: Segment only valid while transaction is open!"
  [{:keys [env txn-ptr arena]} ^bytes key-bytes]
  (let [{:keys [dbi]} env]
    ;; Confined arena for the KEY, finished with on return. The VALUE segment is
    ;; bound to the TRANSACTION's arena instead, since the caller reads it inside
    ;; with-read-txn -- so an escape past the txn throws rather than reading
    ;; unmapped pages.
    (with-open [scratch (Arena/ofConfined)]
      (with-pooled-vals env [data-val]
        (let [key-val (make-mdb-val scratch key-bytes)
              rc (mdb-get txn-ptr dbi key-val data-val)]
          (cond
            (zero? rc) (read-mdb-val-segment data-val arena)
            (= rc MDB_NOTFOUND) nil
            :else (check-rc rc "mdb_get")))))))

(defn get-buffer
  "Get value as ByteBuffer within a read transaction. Zero-copy.
   Returns ByteBuffer or nil if not found.
   WARNING: Buffer only valid while transaction is open!"
  ^ByteBuffer [txn ^bytes key-bytes]
  (when-let [[size seg] (get-segment txn key-bytes)]
    (segment->byte-buffer seg size)))

(def ^:private EINVAL 22)

(defn- open-env-once
  "One attempt at `open-env`. Any failure after `mdb_env_create` closes the
   handle (LMDB requires it: \"if this function fails, mdb_env_close() must be
   called\") and the arena before rethrowing, so a failed open leaks nothing."
  [path map-size flags]
  (let [arena (mem/shared-arena)
        env-ptr-holder (mem/alloc-instance ::mem/pointer arena)
        read-only? (pos? (bit-and flags MDB_RDONLY))]
    (try
      (check-rc (mdb-env-create env-ptr-holder) "mdb_env_create")
      (catch Throwable t
        (.close ^Arena arena)
        (throw t)))
    (let [env-ptr (mem/read-address env-ptr-holder 0)]
      (try
        (check-rc (mdb-env-set-mapsize env-ptr map-size) "mdb_env_set_mapsize")
        (check-rc (mdb-env-set-maxdbs env-ptr 1) "mdb_env_set_maxdbs")
        (check-rc (mdb-env-open env-ptr path flags 0644) "mdb_env_open")
        ;; Open default database
        (let [txn-ptr-holder (mem/alloc-instance ::mem/pointer arena)
              ;; Use read txn if read-only mode
              txn-flags (if read-only? MDB_RDONLY 0)]
          (check-rc (mdb-txn-begin env-ptr nil txn-flags txn-ptr-holder) "mdb_txn_begin")
          (let [txn-ptr (mem/read-address txn-ptr-holder 0)
                dbi-holder (mem/alloc-instance ::mem/int arena)
                ;; Don't use MDB_CREATE for read-only (DB already exists)
                dbi-flags (if read-only? 0 MDB_CREATE)
                rc (mdb-dbi-open txn-ptr nil dbi-flags dbi-holder)]
            (when-not (zero? rc)
              (mdb-txn-abort txn-ptr)
              (check-rc rc "mdb_dbi_open"))
            (let [dbi (mem/read-int dbi-holder 0)]
              (check-rc (mdb-txn-commit txn-ptr) "mdb_txn_commit")
              ;; Create per-env pools to avoid cross-env use-after-free
              (->LMDBEnv env-ptr dbi arena
                         (ConcurrentLinkedDeque.)
                         (ConcurrentLinkedDeque.)
                         (AtomicBoolean. false)
                         (AtomicLong. 0)))))
        (catch Throwable t
          (mdb-env-close env-ptr)
          (.close ^Arena arena)
          (throw t))))))

(def ^:private open-attempts
  "How often `open-env` retries the close race below before giving up."
  50)

(defn open-env
  "Open an LMDB environment. Returns LMDBEnv record.

   Options:
     :map-size  - Size of memory map in bytes (default 1GB)
     :flags     - Environment flags (default 0)
                  Use MDB_RDONLY for read-only access to existing DB
                  (allows concurrent reading while another process writes)

   RETRIES ONE LMDB RACE: opening while the environment's last other user is
   closing it. A closing process that finds itself alone takes the lock file's
   exclusive lock and DESTROYS the shared mutexes in it. An opener that asked for
   the exclusive lock during that moment is refused, waits for a shared lock,
   gets it once the closer is gone -- and then trusts a lock file whose mutexes
   are destroyed: its first transaction fails with EINVAL (glibc's answer for a
   destroyed robust mutex). Nothing is written and nothing is corrupt; the handle
   is simply unusable. Closing it and opening again works, because an opener
   that is alone takes the exclusive lock and re-initialises the mutexes. So an
   EINVAL from the FIRST transaction is retried with a short backoff, and after
   `open-attempts` it surfaces as `:konserve-lmdb/environment-open-race`, which a
   caller may retry too. Seen with two processes opening a fresh directory at
   once under load, where one had already finished and closed."
  [path & {:keys [map-size flags]
           :or {map-size (* 1024 1024 1024)
                flags 0}}]
  ;; MDB_NOTLS, always. Without it LMDB parks each read transaction's lock-table slot in
  ;; THREAD-LOCAL storage: "Starting a read-only transaction normally ties a lock table
  ;; slot to the current thread until the environment closes or the thread exits", and the
  ;; table holds only 126 slots by default. We run on core.async's dispatch pool and on
  ;; arbitrary caller threads, so slots would be pinned by threads that never touch LMDB
  ;; again, until the process eventually hits MDB_READERS_FULL. NOTLS ties the slot to the
  ;; transaction instead of the thread, which is what a thread-pooled caller needs — and it
  ;; is what makes the exported zero-copy read API (with-read-txn / get-segment) safe to
  ;; hold across a go-block park. It costs nothing.
  (let [flags (bit-or flags MDB_NOTLS)]
    (loop [attempt 1]
      (let [r (try (open-env-once path map-size flags)
                   (catch clojure.lang.ExceptionInfo e
                     (let [{:keys [rc context]} (ex-data e)]
                       (if (and (= rc EINVAL) (= context "mdb_txn_begin"))
                         ::close-race
                         (throw e)))))]
        (cond
          (not= r ::close-race) r

          (< attempt open-attempts)
          (do (Thread/sleep (long (+ attempt (rand-int (* 2 attempt)))))
              (recur (inc attempt)))

          :else
          (throw (ex-info (str "Could not open the LMDB environment at " path ": its first "
                               "transaction failed with EINVAL " open-attempts " times. "
                               "That is LMDB's lock file caught mid-close by another "
                               "process; retry the open.")
                          {:type :konserve-lmdb/environment-open-race
                           :rc EINVAL :path path :attempts open-attempts})))))))

(defn close-env
  "Close an LMDB environment. IDEMPOTENT, and it DRAINS in-flight operations first.

   `mdb_env_close` munmaps the data file and frees the `MDB_env`. Anything still inside a
   transaction then writes through a dangling `env->me_map` — which is a SIGSEGV (SEGV_MAPERR),
   not an exception. Callers cannot prevent that for us: konserve's tiered read-through warm is
   deliberately fire-and-forget, so writes are still running when the store is released.

   So: flip the closed flag FIRST (late arrivals now throw), then wait for every op already
   inside to finish, and only then close. The compare-and-set also makes a double release
   harmless, instead of a second `mdb_env_close` on a freed env.

   Setting the flag before draining is what bounds the wait: no new op can join, so the counter
   is monotonically falling. Ops are native LMDB calls, so this is a short park, not a spin."
  [{:keys [env-ptr arena ^AtomicBoolean closed? ^AtomicLong in-flight]}]
  (when (.compareAndSet closed? false true)
    (loop []
      (when (pos? (.get in-flight))
        (LockSupport/parkNanos 50000)   ; 50µs
        (recur)))
    (mdb-env-close env-ptr)
    ;; The env arena is Arena/ofShared, which must be closed explicitly --
    ;; otherwise every per-env native allocation is retained for the life of the
    ;; process. Safe here because the drain above has completed, and it has the
    ;; bonus that a stale pooled segment becomes IllegalStateException rather
    ;; than undefined behaviour.
    (when arena (.close ^Arena arena))))

(defn env-sync
  "Force sync environment to disk."
  [{:keys [env-ptr] :as env}]
  (with-env-op env
    (check-rc (mdb-env-sync env-ptr 1) "mdb_env_sync")))

;;; Write Transaction for Atomic Read-Modify-Write

(defrecord WriteTxn [env txn-ptr])

(defn begin-write-txn
  "Begin a write transaction. Returns WriteTxn.
   LMDB only allows one write transaction at a time - concurrent calls block.
   MUST call commit-write-txn or abort-write-txn when done!"
  ^WriteTxn [{:keys [env-ptr] :as env}]
  (with-pooled-ptr [holder env]
    (check-rc (mdb-txn-begin env-ptr nil 0 holder) "mdb_txn_begin")
    (->WriteTxn env (mem/read-address holder 0))))

(defn commit-write-txn
  "Commit and close a write transaction."
  [{:keys [txn-ptr]}]
  (check-rc (mdb-txn-commit txn-ptr) "mdb_txn_commit"))

(defn abort-write-txn
  "Abort and close a write transaction."
  [{:keys [txn-ptr]}]
  (mdb-txn-abort txn-ptr))

(defmacro with-write-txn
  "Execute body within a write transaction. Commits on success, aborts on exception.
   LMDB serializes write transactions, so this provides atomicity for read-modify-write.

   Usage:
     (with-write-txn [txn env]
       (let [old-val (get-in-txn txn key-bytes decode-fn)]
         (put-in-txn txn key-bytes (encode new-val))))"
  [[txn-sym env] & body]
  ;; The read lock spans the WHOLE transaction, not just the begin: close must not be able to
  ;; munmap between our begin and our commit.
  ;;
  ;; `consumed?` is set BEFORE the commit call, not after. mdb_txn_commit FREES THE TRANSACTION
  ;; HANDLE WHETHER IT SUCCEEDS OR FAILS ("The transaction handle is freed... it and its cursors
  ;; must not be used again after this call") — and it can fail: MDB_MAP_FULL, ENOSPC, EIO.
  ;; check-rc turns that into a throw, which used to land in the catch below and call
  ;; mdb_txn_abort on the freed handle. That double-free unlocks LMDB's writer mutex a second
  ;; time, so two threads run write transactions at once and corrupt the page allocator.
  `(with-env-op ~env
     (let [~txn-sym (begin-write-txn ~env)
           consumed?# (volatile! false)]
       (try
         (let [result# (do ~@body)]
           (vreset! consumed?# true)
           (commit-write-txn ~txn-sym)
           result#)
         (catch Throwable t#
           (when-not @consumed?# (abort-write-txn ~txn-sym))
           (throw t#))))))

;;; Cursors

(defn open-cursor
  "Open a cursor on `txn` (a ReadTxn or a WriteTxn). Caller must close it."
  [{:keys [env txn-ptr]}]
  (let [{:keys [dbi]} env]
    (with-pooled-ptr [holder env]
      (check-rc (mdb-cursor-open txn-ptr dbi holder) "mdb_cursor_open")
      (mem/read-address holder 0))))

(defmacro with-cursor
  "Execute body with a cursor open on `txn`, closing it on the way out.

   Takes no env lock of its own: both `with-read-txn` and `with-write-txn`
   already hold it for the whole enclosing transaction, which is where it
   belongs. Taking it here instead was a bug -- the count fell back to zero
   while the read transaction was still open.

   The cursor is closed BEFORE the enclosing transaction ends, which is required
   for read txns and harmless for write txns.

   Usage:
     (with-read-txn [txn env]
       (with-cursor [cur txn]
         (cursor-seek cur key-bytes)))"
  [[cursor-sym txn] & body]
  `(let [~cursor-sym (open-cursor ~txn)]
     (try
       ~@body
       (finally (mdb-cursor-close ~cursor-sym)))))

(defmacro with-cursor-scope
  "Bind `arena` to a confined Arena and `key-val`/`data-val` to MDB_vals in it.

   Deliberately confined rather than allocated from the env's arena the way
   `lmdb-keys` does: the env arena is never freed, so per-query scanning against
   it grows the process without bound. Allocate once per scan, not per step."
  [[arena-sym key-val-sym data-val-sym] & body]
  `(with-open [~arena-sym (Arena/ofConfined)]
     (let [~key-val-sym  (mem/alloc-instance MDB_val ~arena-sym)
           ~data-val-sym (mem/alloc-instance MDB_val ~arena-sym)]
       ~@body)))

(defn cursor-get!
  "Move `cursor` by `op`, returning true if positioned and false on MDB_NOTFOUND.

   `key-bytes` is the input key for positioning ops (MDB_SET_RANGE, MDB_SET_KEY)
   and nil otherwise. After a true return, read the position with `read-mdb-val`
   on `key-val` / `data-val`.

   Unlike `lmdb-keys`, this distinguishes MDB_NOTFOUND from a real error rather
   than treating every non-zero rc as end-of-scan, which silently truncates."
  [cursor-ptr arena key-val data-val op ^bytes key-bytes]
  (when key-bytes (fill-mdb-val arena key-val key-bytes))
  (let [rc (mdb-cursor-get cursor-ptr key-val data-val op)]
    (cond
      (zero? rc)           true
      (= rc MDB_NOTFOUND)  false
      :else                (do (check-rc rc "mdb_cursor_get") false))))

(defn compact-to!
  "Copy this environment to `path`, omitting free pages.

   THE ONLY WAY TO RETURN SPACE TO THE OS. `gc!` frees pages for LMDB to reuse,
   but the map file never shrinks -- its high-water mark is permanent. This
   writes a fresh file containing only live pages, sequentially renumbered.

   Runs inside a read transaction, so it does NOT block writers; the copy is a
   snapshot from the moment it starts, and writes landing during the copy are
   not in it. So the sequence is: compact to a new path, stop writers, copy any
   delta or simply accept the snapshot, swap, delete the old.

   Needs room for both copies. Per lmdb.h it fails outright if the environment
   has suffered a page leak."
  [env ^String path]
  (.mkdirs (java.io.File. path))
  (with-env-op env
    (check-rc (mdb-env-copy2 (:env-ptr env) path MDB_CP_COMPACT) "mdb_env_copy2"))
  path)

(defn ubcmp
  "Unsigned byte comparison -- what LMDB's default comparator does."
  ^long [^bytes a ^bytes b]
  (let [n (min (alength a) (alength b))]
    (loop [i 0]
      (cond
        (= i n) (Long/compare (alength a) (alength b))
        (not= (bit-and (aget a i) 0xff) (bit-and (aget b i) 0xff))
        (Long/compare (bit-and (aget a i) 0xff) (bit-and (aget b i) 0xff))
        :else (recur (inc i))))))

(defn- val-source
  "The value at the cursor as a boring ByteSource over LMDB's mapped bytes.

   BOUND TO `arena`, which is the whole safety argument: `read-mdb-val-segment`
   without one yields a GLOBAL-SCOPE segment, so a read after the transaction
   ends is a SIGSEGV or silent garbage. Bound, the same mistake is an
   IllegalStateException at the point of misuse."
  [dv arena]
  (when-let [[_ ^MemorySegment seg] (read-mdb-val-segment dv arena)]
    (org.replikativ.boring.ffm.SegmentSource. seg)))

(defn scan-chunk
  "Up to `:limit` entries in `[start, end)` as `[key-bytes value-bytes]`.

   Opts:
     :start :end  -- byte bounds, both nullable; :start inclusive, :end exclusive
     :limit       -- max entries
     :values?     -- false skips the value entirely, touching no value pages
     :reverse?    -- walk descending, from :end back toward :start
     :key-pred    -- predicate on raw key bytes; a rejected key never has its
                     value copied or decoded
     :row-fn      -- `(fn [key-bytes value-source])` run PER ROW INSIDE the
                     transaction, REPLACING THE VALUE with its result. The pair
                     shape is kept -- `[key-bytes mapped]` -- because chunking
                     resumes from the last raw key and version dedupe groups by
                     it, so neither can be given up. `value-source` is a boring
                     ByteSource over LMDB's mapped bytes, so the value is never
                     copied wholesale; only the bytes actually read are staged,
                     into the Reader's reusable scratch buffer.

   `:row-fn` EXISTS BECAUSE THE COPY CANNOT SIMPLY BE DROPPED. Without it this
   returns pairs that outlive the transaction, so the value has to be copied out
   -- 24 us of the 26 us it costs to project one field from a 245 KB blob, and
   the reason the advantage over Postgres stops growing with document size. A
   row-fn does its work while the mapping is still valid, so only finished
   values escape.

   THE SOURCE IS BOUND TO THIS SCAN'S ARENA. A row-fn that retains it and reads
   afterwards raises IllegalStateException at the point of misuse, rather than
   reading freed pages -- which is what an unbound segment would do, silently.
   So: realise what you need inside the row-fn; do not return anything lazy over
   it. `konserve-lmdb.store/project` and `scan` both realise, which is what
   makes them eligible.

   A row-fn also runs EAGERLY, per chunk, so an exception surfaces when the
   chunk is fetched rather than when a lazy seq is later consumed.

   ONE SHORT READ TRANSACTION, opened and closed inside this call. That is the
   point of chunking rather than exposing a cursor: LMDB reuses freed pages only
   once no read transaction older than the freeing transaction remains, so a
   scan that holds a single long-lived read txn PINS THE FREELIST and GC's freed
   pages are never reused -- the map grows precisely when collection was
   supposed to stop it. Callers stitch chunks together instead.

   Descending is NOT the ascending walk reversed: it seeks to `end` and steps
   back. MDB_SET_RANGE lands on the first key >= end, so one MDB_PREV gives the
   last key < end; when `end` is past every key SET_RANGE reports NOTFOUND and
   MDB_LAST is the entry point instead."
  [env {:keys [^bytes start ^bytes end limit values? reverse? key-pred row-fn]}]
  (let [limit (long limit)]
    (with-read-txn [txn env]
      (with-cursor [cur txn]
        (with-cursor-scope [ar kv dv]
          (loop [acc (transient [])
                 n 0
                 first? true]
            (if (>= n limit)
              (persistent! acc)
              (let [[op seek]
                    (cond
                      (and first? reverse?) (if end [MDB_SET_RANGE end] [MDB_LAST nil])
                      first?                (if start [MDB_SET_RANGE start] [MDB_FIRST nil])
                      reverse?              [MDB_PREV nil]
                      :else                 [MDB_NEXT nil])
                    found (cursor-get! cur ar kv dv op seek)
                    ;; Seeking to `end` lands ON or AFTER it, so step back once
                    ;; to reach the first key actually inside the range. If
                    ;; `end` is past every key, SET_RANGE fails and MDB_LAST is
                    ;; the correct entry point.
                    found (if (and first? reverse? end)
                            (if found
                              (cursor-get! cur ar kv dv MDB_PREV nil)
                              (cursor-get! cur ar kv dv MDB_LAST nil))
                            found)]
                (if-not found
                  (persistent! acc)
                  (let [kb (read-mdb-val kv)
                        out? (if reverse?
                               (and start (< (ubcmp kb start) 0))
                               (and end (>= (ubcmp kb end) 0)))]
                    (cond
                      out? (persistent! acc)
                      ;; A rejected key costs a key copy and nothing else -- no
                      ;; value copy, no value decode downstream.
                      (and key-pred (not (key-pred kb)))
                      (recur acc n false)
                      :else
                      (recur (conj! acc
                                    [kb (when values?
                                          (if row-fn
                                            (row-fn kb (val-source dv ar))
                                            (read-mdb-val dv)))])
                             (inc n) false))))))))))))

(defn key-successor
  "The smallest key strictly greater than `k`.

   Appending 0x00 works because every key greater than `k` either extends it --
   the shortest such extension being k||0x00 -- or differs at some position with
   a larger byte, which sorts above k||0x00 too. Used to resume a chunked scan
   without re-reading the last entry."
  ^bytes [^bytes k]
  (let [n (alength k)
        out (byte-array (inc n))]
    (System/arraycopy k 0 out 0 n)
    out))

(defn empty-in-txn?
  "Is the database empty, as `txn` (read or write) sees it? A cursor step to the
   first entry, so O(1)."
  [txn]
  (with-cursor [cur txn]
    (with-cursor-scope [ar kv dv]
      (let [rc (mdb-cursor-get cur kv dv MDB_FIRST)]
        (cond
          (zero? rc)          false
          (= rc MDB_NOTFOUND) true
          :else               (do (check-rc rc "mdb_cursor_get") true))))))

(defn empty-db?
  "Is the database empty? A cursor step to the first entry, so this is O(1)
   rather than the O(n) `lmdb-keys` would cost to answer the same question."
  [env]
  (with-read-txn [txn env]
    (empty-in-txn? txn)))

(defn get-in-txn
  "Get value within a transaction (read or write). Returns byte array or nil."
  [{:keys [env txn-ptr]} ^bytes key-bytes]
  (let [{:keys [dbi]} env]
    ;; Use confined arena for data - freed when scope exits
    (with-open [scratch (Arena/ofConfined)]
      (with-pooled-vals env [key-val data-val]
        (fill-mdb-val scratch key-val key-bytes)
        (let [rc (mdb-get txn-ptr dbi key-val data-val)]
          (cond
            (zero? rc) (read-mdb-val data-val)
            (= rc MDB_NOTFOUND) nil
            :else (check-rc rc "mdb_get")))))))

(defn entry-in-txn
  "The bytes stored at `key-bytes` as `txn` (read or write) sees them: nil when
   the key is ABSENT, and an EMPTY array for a zero-length value.

   `get-in-txn` answers nil for both, because `read-mdb-val` drops a zero-length
   value. That is fine for a read and wrong for a presence decision: a
   create-only write took the empty value for absence and overwrote it. This
   decides on `mdb_get`'s return code instead."
  ^bytes [{:keys [env txn-ptr]} ^bytes key-bytes]
  (let [{:keys [dbi]} env]
    (with-open [scratch (Arena/ofConfined)]
      (with-pooled-vals env [key-val data-val]
        (fill-mdb-val scratch key-val key-bytes)
        (let [rc (mdb-get txn-ptr dbi key-val data-val)]
          (cond
            (zero? rc) (or (read-mdb-val data-val) (byte-array 0))
            (= rc MDB_NOTFOUND) nil
            :else (check-rc rc "mdb_get")))))))

(defn get-decode-in-txn
  "Get and decode value within a transaction. Zero-copy decode.
   decode-fn takes a ByteBuffer and returns the decoded value."
  [{:keys [env txn-ptr]} ^bytes key-bytes decode-fn]
  (let [{:keys [dbi]} env]
    ;; Use confined arena for data - freed when scope exits
    (with-open [scratch (Arena/ofConfined)]
      (with-pooled-vals env [key-val data-val]
        (fill-mdb-val scratch key-val key-bytes)
        (let [rc (mdb-get txn-ptr dbi key-val data-val)]
          (cond
            (zero? rc)
            ;; decode-fn is caller-supplied and DOES throw in practice -- a
            ;; Direct-API blob has no konserve wrapper -- so this must not be
            ;; on a happy-path return.
            ;; Bound to `scratch`, which closes when this call returns -- exactly
            ;; the window in which the mapping is valid. A decode-fn that retains
            ;; the buffer then fails loudly instead of reading freed pages;
            ;; store/get-decode takes a caller-supplied fn, so that is a real
            ;; escape route.
            (when-let [[size seg] (read-mdb-val-segment data-val scratch)]
              (decode-fn (segment->byte-buffer seg size)))
            (= rc MDB_NOTFOUND) nil
            :else (check-rc rc "mdb_get")))))))

(defn put-in-txn
  "Put a key-value pair within a write transaction."
  [{:keys [env txn-ptr]} ^bytes key-bytes ^bytes val-bytes]
  (let [{:keys [dbi]} env]
    ;; Use confined arena for data - freed when scope exits
    (with-open [scratch (Arena/ofConfined)]
      (with-pooled-vals env [key-val data-val]
        (fill-mdb-val scratch key-val key-bytes)
        (fill-mdb-val scratch data-val val-bytes)
        (check-rc (mdb-put txn-ptr dbi key-val data-val 0) "mdb_put")))))

(defn del-in-txn
  "Delete a key within a write transaction. Returns true if key existed."
  [{:keys [env txn-ptr]} ^bytes key-bytes]
  (let [{:keys [dbi]} env]
    ;; Use confined arena for data - freed when scope exits
    (with-open [scratch (Arena/ofConfined)]
      (let [rc (with-pooled-vals env [key-val]
                 (fill-mdb-val scratch key-val key-bytes)
                 (mdb-del txn-ptr dbi key-val nil))]
        (when (and (not (zero? rc)) (not= rc MDB_NOTFOUND))
          (check-rc rc "mdb_del"))
        (zero? rc)))))

(defn lmdb-get
  "Get a value by key. Returns byte array or nil if not found."
  [{:keys [env-ptr dbi] :as env} ^bytes key-bytes]
  (with-env-op env
    (let [txn-ptr (with-pooled-ptr [holder env]
                    (check-rc (mdb-txn-begin env-ptr nil MDB_RDONLY holder) "mdb_txn_begin")
                    (mem/read-address holder 0))]
      (do
        ;; Use confined arena for data - freed when scope exits
        (with-open [scratch (Arena/ofConfined)]
          (try
            (with-pooled-vals env [key-val data-val]
              (fill-mdb-val scratch key-val key-bytes)
              (let [rc (mdb-get txn-ptr dbi key-val data-val)]
                (cond
                  (zero? rc) (read-mdb-val data-val)
                  (= rc MDB_NOTFOUND) nil
                  :else (check-rc rc "mdb_get"))))
            (finally
              (mdb-txn-abort txn-ptr))))))))

(defn lmdb-get-decode
  "Get and decode a value by key in a single transaction. Zero-copy decode.
   decode-fn takes a ByteBuffer and returns the decoded value.
   Returns nil if not found."
  [{:keys [env-ptr dbi] :as env} ^bytes key-bytes decode-fn]
  (with-env-op env
    (let [txn-ptr (with-pooled-ptr [holder env]
                    (check-rc (mdb-txn-begin env-ptr nil MDB_RDONLY holder) "mdb_txn_begin")
                    (mem/read-address holder 0))]
      (do
        ;; Use confined arena for data - freed when scope exits
        (with-open [scratch (Arena/ofConfined)]
          (try
            (with-pooled-vals env [key-val data-val]
              (fill-mdb-val scratch key-val key-bytes)
              (let [rc (mdb-get txn-ptr dbi key-val data-val)]
                (cond
                  (zero? rc)
                  ;; decode-fn is caller-supplied and does throw in practice --
                  ;; a Direct-API blob has no konserve wrapper -- so the pooled
                  ;; vals must not be returned on the happy path only.
                  (when-let [[size seg] (read-mdb-val-segment data-val scratch)]
                    (decode-fn (segment->byte-buffer seg size)))
                  (= rc MDB_NOTFOUND) nil
                  :else (check-rc rc "mdb_get"))))
            (finally
              (mdb-txn-abort txn-ptr))))))))

(defn lmdb-put
  "Put a key-value pair."
  [{:keys [env-ptr dbi] :as env} ^bytes key-bytes ^bytes val-bytes]
  (with-env-op env
    (let [txn-ptr (with-pooled-ptr [holder env]
                    (check-rc (mdb-txn-begin env-ptr nil 0 holder) "mdb_txn_begin")
                    (mem/read-address holder 0))
          ;; set BEFORE the commit call: mdb_txn_commit frees the handle even when it FAILS,
          ;; so aborting after a failed commit is a double-free (see with-write-txn).
          consumed? (volatile! false)]
      (do
        ;; Use confined arena for data - freed when scope exits
        (with-open [scratch (Arena/ofConfined)]
          (try
            (do
              (with-pooled-vals env [key-val data-val]
                (fill-mdb-val scratch key-val key-bytes)
                (fill-mdb-val scratch data-val val-bytes)
                ;; mdb_put fails on MDB_MAP_FULL, which is a STEADY STATE until
                ;; the map size is raised. Returning the pooled vals only on
                ;; success made that a tight leak loop against an arena that is
                ;; never freed.
                (check-rc (mdb-put txn-ptr dbi key-val data-val 0) "mdb_put"))
              (vreset! consumed? true)
              (check-rc (mdb-txn-commit txn-ptr) "mdb_txn_commit"))
            (catch Throwable t
              (when-not @consumed? (mdb-txn-abort txn-ptr))
              (throw t))))))))

(defn lmdb-del
  "Delete a key."
  [{:keys [env-ptr dbi] :as env} ^bytes key-bytes]
  (with-env-op env
    (let [txn-ptr (with-pooled-ptr [holder env]
                    (check-rc (mdb-txn-begin env-ptr nil 0 holder) "mdb_txn_begin")
                    (mem/read-address holder 0))
          consumed? (volatile! false)]
      (do
        ;; Use confined arena for data - freed when scope exits
        (with-open [scratch (Arena/ofConfined)]
          (try
            (let [rc (with-pooled-vals env [key-val]
                       (fill-mdb-val scratch key-val key-bytes)
                       (mdb-del txn-ptr dbi key-val nil))]
              (when (and (not (zero? rc)) (not= rc MDB_NOTFOUND))
                (check-rc rc "mdb_del"))
              (vreset! consumed? true)
              (check-rc (mdb-txn-commit txn-ptr) "mdb_txn_commit")
              (zero? rc))
            (catch Throwable t
              (when-not @consumed? (mdb-txn-abort txn-ptr))
              (throw t))))))))

(defn lmdb-keys
  "Return all keys in the database as a vector of byte arrays."
  [{:keys [env-ptr dbi arena] :as env}]
  (with-env-op env
    ;; A CONFINED arena, not the env's shared one: the shared arena is never
    ;; freed, so allocating from it here permanently grew the process on every
    ;; call -- and this is konserve's GC enumeration path. The MDB_vals still
    ;; need stable memory across the cursor loop, which a confined arena scoped
    ;; to the whole loop provides.
    (with-open [^Arena scratch (Arena/ofConfined)]
      (let [arena scratch
            txn-ptr-holder (mem/alloc-instance ::mem/pointer arena)]
        (check-rc (mdb-txn-begin env-ptr nil MDB_RDONLY txn-ptr-holder) "mdb_txn_begin")
        (let [txn-ptr (mem/read-address txn-ptr-holder 0)]
          (try
            (let [cursor-holder (mem/alloc-instance ::mem/pointer arena)]
              (check-rc (mdb-cursor-open txn-ptr dbi cursor-holder) "mdb_cursor_open")
              (let [cursor-ptr (mem/read-address cursor-holder 0)
                    key-val (mem/alloc-instance MDB_val arena)
                    data-val (mem/alloc-instance MDB_val arena)]
                (try
                  (loop [keys []
                         op MDB_FIRST]
                    (let [rc (mdb-cursor-get cursor-ptr key-val data-val op)]
                      (if (zero? rc)
                        (recur (conj keys (read-mdb-val key-val)) MDB_NEXT)
                        keys)))
                  (finally
                    (mdb-cursor-close cursor-ptr)))))
            (finally
              (mdb-txn-abort txn-ptr))))))))

(defn lmdb-multi-get
  "Get multiple values by keys. Returns map of key-bytes -> val-bytes.
   Only includes keys that were found."
  [{:keys [env-ptr dbi] :as env} keys-bytes]
  (with-env-op env
    (if (empty? keys-bytes)
      {}
      (let [txn-ptr (with-pooled-ptr [holder env]
                      (check-rc (mdb-txn-begin env-ptr nil MDB_RDONLY holder) "mdb_txn_begin")
                      (mem/read-address holder 0))]
        (do
          ;; Use confined arena for all key data in this batch - freed when scope exits
          (with-open [scratch (Arena/ofConfined)]
            (try
              (with-pooled-vals env [key-val data-val]
                (reduce (fn [acc key-bytes]
                          (fill-mdb-val scratch key-val key-bytes)
                          (let [rc (mdb-get txn-ptr dbi key-val data-val)]
                            (if (zero? rc)
                              (assoc acc key-bytes (read-mdb-val data-val))
                              acc)))
                        {}
                        keys-bytes))
              (finally
                (mdb-txn-abort txn-ptr)))))))))

(defn lmdb-multi-put
  "Put multiple key-value pairs in a single transaction.
   kv-pairs is a sequence of [key-bytes val-bytes] pairs."
  [{:keys [env-ptr dbi] :as env} kv-pairs]
  (when (seq kv-pairs)
    (with-env-op env
      (let [txn-ptr (with-pooled-ptr [holder env]
                      (check-rc (mdb-txn-begin env-ptr nil 0 holder) "mdb_txn_begin")
                      (mem/read-address holder 0))
            consumed? (volatile! false)]
        (do
          ;; Use confined arena for all key/value data in this batch - freed when scope exits
          (with-open [scratch (Arena/ofConfined)]
            (try
              (with-pooled-vals env [key-val data-val]
                (doseq [[key-bytes val-bytes] kv-pairs]
                  (fill-mdb-val scratch key-val key-bytes)
                  (fill-mdb-val scratch data-val val-bytes)
                  ;; MDB_MAP_FULL mid-batch used to leak both pooled vals
                  (check-rc (mdb-put txn-ptr dbi key-val data-val 0) "mdb_put")))
              (vreset! consumed? true)
              (check-rc (mdb-txn-commit txn-ptr) "mdb_txn_commit")
              (catch Throwable t
                (when-not @consumed? (mdb-txn-abort txn-ptr))
                (throw t)))))))))

(defn lmdb-multi-del
  "Delete multiple keys in a single transaction.
   Returns map of key-bytes -> existed? (true if was deleted)."
  [{:keys [env-ptr dbi] :as env} keys-bytes]
  (if (empty? keys-bytes)
    {}
    (with-env-op env
      (let [txn-ptr (with-pooled-ptr [holder env]
                      (check-rc (mdb-txn-begin env-ptr nil 0 holder) "mdb_txn_begin")
                      (mem/read-address holder 0))
            consumed? (volatile! false)]
        (do
          ;; Use confined arena for all key data in this batch - freed when scope exits
          (with-open [scratch (Arena/ofConfined)]
            (try
              (let [results (reduce (fn [acc key-bytes]
                                      (let [key-val (make-mdb-val scratch key-bytes)
                                            rc (mdb-del txn-ptr dbi key-val nil)]
                                        (assoc acc key-bytes (zero? rc))))
                                    {}
                                    keys-bytes)]
                (vreset! consumed? true)
                (check-rc (mdb-txn-commit txn-ptr) "mdb_txn_commit")
                results)
              (catch Throwable t
                (when-not @consumed? (mdb-txn-abort txn-ptr))
                (throw t)))))))))

(comment
  ;; Usage example
  (def env (open-env "/tmp/test-lmdb"))
  (lmdb-put env (.getBytes "hello") (.getBytes "world"))
  (String. (lmdb-get env (.getBytes "hello")))
  ;; => "world"
  (map #(String. %) (lmdb-keys env))
  (close-env env))
