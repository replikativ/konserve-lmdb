(ns konserve-lmdb.keys
  "Order-preserving key encoding (format v2).

   Byte order equals value order, so LMDB's default unsigned-memcmp comparator
   puts keys in the order a user would expect and prefix/range scans mean
   something. v1's `buffer/encode` wrote `tag | length | content`, which orders
   by (type, length, content) -- deterministic, but not the key's order, so
   \"z\" sorted after \"aa\" and negative integers sorted last.

   A store key wraps the user key in a tuple, with an optional version slot:

     mode A (overwrite in place)  0x2A enc(K) 0x00
     mode B (append versions)     0x2A enc(K) 0x20 <8B seq> 0x00

   ## The invariant

   NO VALUE ENCODING MAY BEGIN WITH A BYTE <= 0x20. Every type tag is >= 0x21;
   0x00 is the terminator and 0x20 is the version slot.

   This is what makes versions of one key CONTIGUOUS -- no other user key can
   sort between two versions of K -- which in turn is what lets GC be a single
   sequential scan, `-keys` dedupe by stepping to the next group, and a point
   read be seek-then-step-back. Fuzzing 1501 random keys: 0 broken groups with
   all tags >= 0x21, 46 broken once a single tag is 0x00.

   Worth stating because the scheme is otherwise FoundationDB's tuple layer and
   FDB'S NULL TAG IS 0x00. Copied wholesale, `[\"a\" nil]` sorts between
   `[\"a\"]`'s entries and breaks grouping. (FDB patches this with a special
   escape for null inside nested tuples.)

   Two choices below are load-bearing for GROUPING, not merely for
   self-delimitation, and must not be \"simplified\" away:

     * The string terminator. \"a\" vs \"a b\": the space is 0x20. Grouping
       survives only because the terminator sits where \"a b\" has its 0x20.
     * The escape byte being 0xFF. enc(\"a\") is a proper prefix of
       enc(\"a\\0\"); safe only because 0xFF > 0x20. A 0x00 0x01 escape -- a
       common alternative -- would break grouping.

   ## Ordering caveats, deliberate

   * Types group by tag; there is no cross-type numeric order, so 5 < 5.5 < 6
     does NOT hold across long and double. Mixing them in one keyspace orders
     all longs before all doubles.
   * Strings order by CODEPOINT, which is UTF-8 byte order. Clojure's `compare`
     is `String.compareTo`, i.e. UTF-16 code-unit order, and the two disagree on
     supplementary characters: U+10000 sorts after U+E000 by codepoint and
     before it by compareTo. Codepoint order is the one this encoding provides.
   * Date and Instant order by time WITHIN their own tag, but -- like long vs
     double -- they are type-segregated: a Date and an Instant at the same moment
     do not sort together. Instant keeps nanosecond precision (seconds + nanos);
     Date keeps only millis (a java.sql.Timestamp key truncates to millis).
   * NaN has no meaningful position and is rejected rather than given one."
  (:import [java.io ByteArrayOutputStream]
           [java.nio.charset StandardCharsets]
           [java.util UUID Date]
           [java.time Instant]))

(set! *warn-on-reflection* true)

;;; Tags. Every one is >= 0x21 -- see the invariant above.

(def ^:const terminator   0x00)
(def ^:const version-slot 0x20)
(def ^:const escape       0xFF)

(def ^:const tag-nil     0x21)
(def ^:const tag-false   0x22)
(def ^:const tag-true    0x23)
(def ^:const tag-long    0x24)
(def ^:const tag-double  0x25)
(def ^:const tag-string  0x26)
(def ^:const tag-keyword 0x27)
(def ^:const tag-symbol  0x28)
(def ^:const tag-uuid    0x29)
(def ^:const tag-vector  0x2A)
(def ^:const tag-date    0x2B)   ; java.util.Date  (epoch millis)
(def ^:const tag-instant 0x2C)   ; java.time.Instant (epoch seconds + nanos)

;;; Encoding

(defn- write-u64!
  "Write `x` as 8 big-endian bytes. Callers pre-flip so unsigned byte order
   matches signed value order."
  [^ByteArrayOutputStream out ^long x]
  (dotimes [i 8]
    (.write out (int (bit-and (unsigned-bit-shift-right x (* 8 (- 7 i))) 0xff)))))

(defn- write-u32!
  "Write `x` (a non-negative int) as 4 big-endian bytes. Used for Instant nanos,
   which are 0..999999999, so unsigned byte order already matches value order."
  [^ByteArrayOutputStream out ^long x]
  (dotimes [i 4]
    (.write out (int (bit-and (unsigned-bit-shift-right x (* 8 (- 3 i))) 0xff)))))

(defn- write-escaped!
  "UTF-8 with 0x00 escaped as 0x00 0xFF, then a 0x00 terminator.

   Self-delimiting AND order-preserving. Unambiguous because 0xFF never occurs
   in valid UTF-8, so the escape is unreachable by accident."
  [^ByteArrayOutputStream out ^String s]
  (let [bs (.getBytes s StandardCharsets/UTF_8)]
    (dotimes [i (alength bs)]
      (let [b (bit-and (aget bs i) 0xff)]
        (.write out b)
        (when (zero? b) (.write out escape))))
    (.write out terminator)))

(defn- ordered-long
  "Flip the sign bit so unsigned byte order matches signed order: -5 becomes
   7FFF..FB and 1 becomes 8000..01, putting negatives first."
  ^long [^long v]
  (bit-xor v Long/MIN_VALUE))

(defn- ordered-double
  "IEEE bits, sign-flipped for positives and fully inverted for negatives --
   otherwise negative doubles sort in reverse among themselves."
  ^long [^double d]
  (let [bits (Double/doubleToLongBits d)]
    (if (neg? bits) (bit-not bits) (bit-xor bits Long/MIN_VALUE))))

(declare encode-into!)

(defn- encode-seq! [^ByteArrayOutputStream out xs]
  (.write out tag-vector)
  (doseq [x xs] (encode-into! out x))
  (.write out terminator))

(defn- named->string
  "Render a keyword/symbol as ns/name so `keyword`/`symbol` reconstruct it."
  ^String [x]
  (if-let [ns (namespace x)] (str ns "/" (name x)) (name x)))

(defn- encode-into! [^ByteArrayOutputStream out x]
  (cond
    (nil? x)     (.write out tag-nil)
    (true? x)    (.write out tag-true)
    (false? x)   (.write out tag-false)

    (or (instance? Long x) (instance? Integer x)
        (instance? Short x) (instance? Byte x))
    (do (.write out tag-long) (write-u64! out (ordered-long (long x))))

    (or (instance? Double x) (instance? Float x))
    (let [d (double x)]
      (when (Double/isNaN d)
        (throw (ex-info "NaN cannot be used in a key: it has no order"
                        {:type :konserve-lmdb/unorderable-key :key x})))
      (.write out tag-double) (write-u64! out (ordered-double d)))

    (string? x)  (do (.write out tag-string)  (write-escaped! out x))
    (keyword? x) (do (.write out tag-keyword) (write-escaped! out (named->string x)))
    (symbol? x)  (do (.write out tag-symbol)  (write-escaped! out (named->string x)))

    (instance? UUID x)
    (do (.write out tag-uuid)
        ;; Both halves sign-flipped so byte order matches UUID.compareTo, which
        ;; compares the halves as SIGNED longs.
        (write-u64! out (ordered-long (.getMostSignificantBits ^UUID x)))
        (write-u64! out (ordered-long (.getLeastSignificantBits ^UUID x))))

    ;; Instant before Date: java.sql.Timestamp is a Date subclass, but an Instant
    ;; is not, so this order is only about which of the two we test first; a
    ;; Timestamp still lands in the Date branch (millis, sub-milli truncated).
    (instance? Instant x)
    (do (.write out tag-instant)
        (write-u64! out (ordered-long (.getEpochSecond ^Instant x)))  ; signed: pre-1970 sorts first
        (write-u32! out (long (.getNano ^Instant x))))                ; 0..1e9, positive

    (instance? Date x)
    (do (.write out tag-date) (write-u64! out (ordered-long (.getTime ^Date x))))

    (sequential? x) (encode-seq! out x)

    :else
    (throw (ex-info (str "Cannot order-encode a key of type " (type x)
                         ". Supported: nil, boolean, integer, double, string, "
                         "keyword, symbol, uuid, date, instant, and sequences of "
                         "those. Maps, sets, ratios and big integers/decimals are "
                         "not yet orderable here and are rejected rather than given "
                         "a meaningless order.")
                    {:type :konserve-lmdb/unsupported-key-type :key x}))))

(defn encode
  "Order-preserving bytes for a user key."
  ^bytes [x]
  (let [out (ByteArrayOutputStream. 32)]
    (encode-into! out x)
    (.toByteArray out)))

;;; Decoding

;;; THE POSITION IS PASSED IN A MUTABLE CELL, not returned.
;;;
;;; The obvious shape for a recursive-descent decoder is `[value next-index]`
;;; per step, and that is what this was. It allocates a two-element vector for
;;; EVERY element of every key, which shows up nowhere in a point read and
;;; everywhere in a scan: decoding one `["u" 7]` was measured at 0.107 us
;;; against about 0.19 us for the entire rest of a `fold` row -- the cursor
;;; step, the row copy out of the mapping and both field lookups combined.
;;;
;;; So the callee writes its end position into `pos` (a one-element long[]
;;; allocated once per key) and returns only the value. Uglier, and worth it
;;; only because this is the innermost loop of every ordered read.

(defn- read-escaped
  "Read an escaped string at `i`, leaving the next index in `pos`."
  ^String [^bytes bs ^long i ^longs pos]
  (let [n (alength bs)]
    ;; SCAN FIRST, then build once. A string containing a literal NUL is the
    ;; rare case; every other string can be constructed straight from the byte
    ;; range, with no ByteArrayOutputStream to grow and no toByteArray copy.
    (loop [j i escaped? false]
      (when (>= j n)
        (throw (ex-info "Truncated key: unterminated string" {:type :konserve-lmdb/bad-key})))
      (let [b (bit-and (aget bs j) 0xff)]
        (cond
          (not (zero? b)) (recur (inc j) escaped?)
          ;; 0x00 followed by 0xFF is a literal NUL; otherwise it terminates.
          (and (< (inc j) n) (= escape (bit-and (aget bs (inc j)) 0xff)))
          (recur (+ j 2) true)
          :else
          (do
            (aset pos 0 (inc j))
            (if-not escaped?
              (String. bs (int i) (int (- j i)) StandardCharsets/UTF_8)
              (let [out (ByteArrayOutputStream. (- j i))]
                (loop [k i]
                  (if (>= k j)
                    (String. (.toByteArray out) StandardCharsets/UTF_8)
                    (let [c (bit-and (aget bs k) 0xff)]
                      (if (zero? c)
                        (do (.write out 0) (recur (+ k 2)))
                        (do (.write out c) (recur (inc k)))))))))))))))

(defn- read-u64
  "Eight big-endian bytes as a long. Unrolled: the loop it replaces was the
   whole cost of decoding an integer key component."
  ^long [^bytes bs ^long i]
  (bit-or (bit-shift-left (long (bit-and (aget bs i) 0xff)) 56)
          (bit-shift-left (long (bit-and (aget bs (+ i 1)) 0xff)) 48)
          (bit-shift-left (long (bit-and (aget bs (+ i 2)) 0xff)) 40)
          (bit-shift-left (long (bit-and (aget bs (+ i 3)) 0xff)) 32)
          (bit-shift-left (long (bit-and (aget bs (+ i 4)) 0xff)) 24)
          (bit-shift-left (long (bit-and (aget bs (+ i 5)) 0xff)) 16)
          (bit-shift-left (long (bit-and (aget bs (+ i 6)) 0xff)) 8)
          (long (bit-and (aget bs (+ i 7)) 0xff))))

(defn- read-u32
  "Four big-endian bytes as a long (inverse of `write-u32!`)."
  ^long [^bytes bs ^long i]
  (bit-or (bit-shift-left (long (bit-and (aget bs i) 0xff)) 24)
          (bit-shift-left (long (bit-and (aget bs (+ i 1)) 0xff)) 16)
          (bit-shift-left (long (bit-and (aget bs (+ i 2)) 0xff)) 8)
          (long (bit-and (aget bs (+ i 3)) 0xff))))

(declare decode-at*)

(defn- decode-seq* [^bytes bs ^long i ^longs pos]
  (let [n (alength bs)]
    (loop [i i acc (transient [])]
      (when (>= i n)
        (throw (ex-info "Truncated key: unterminated tuple" {:type :konserve-lmdb/bad-key})))
      (if (= terminator (bit-and (aget bs i) 0xff))
        (do (aset pos 0 (inc i)) (persistent! acc))
        (let [v (decode-at* bs i pos)]
          (recur (aget pos 0) (conj! acc v)))))))

(defn- decode-at*
  "Decode one value at `i`, leaving the next index in `pos`.

   `case` over LITERAL tag bytes rather than `condp =` over the named
   constants. The tags are contiguous (0x21-0x2A), so this compiles to a
   tableswitch instead of ten sequential comparisons -- but `case` needs
   compile-time literals and `^:const` vars are inlined by the analyzer, too
   late for it. `tags-and-literals-agree` in the key tests pins the two
   together so the duplication cannot drift."
  [^bytes bs ^long i ^longs pos]
  (let [tag (bit-and (aget bs i) 0xff)
        i (inc i)]
    (case tag
      0x21 (do (aset pos 0 i) nil)                             ; tag-nil
      0x23 (do (aset pos 0 i) true)                            ; tag-true
      0x22 (do (aset pos 0 i) false)                           ; tag-false
      0x24 (do (aset pos 0 (+ i 8))                            ; tag-long
               (ordered-long (read-u64 bs i)))
      0x25 (do (aset pos 0 (+ i 8))                            ; tag-double
               ;; inverse of ordered-double: sign bit set means it was a
               ;; positive whose sign we flipped; clear means fully inverted
               (let [x (read-u64 bs i)]
                 (Double/longBitsToDouble
                  (if (neg? x) (bit-xor x Long/MIN_VALUE) (bit-not x)))))
      0x26 (read-escaped bs i pos)                             ; tag-string
      0x27 (keyword (read-escaped bs i pos))                   ; tag-keyword
      0x28 (symbol (read-escaped bs i pos))                    ; tag-symbol
      0x29 (do (aset pos 0 (+ i 16))                           ; tag-uuid
               (UUID. (ordered-long (read-u64 bs i))
                      (ordered-long (read-u64 bs (+ i 8)))))
      0x2A (decode-seq* bs i pos)                              ; tag-vector
      0x2B (do (aset pos 0 (+ i 8))                            ; tag-date
               (Date. (ordered-long (read-u64 bs i))))
      0x2C (do (aset pos 0 (+ i 12))                           ; tag-instant
               (Instant/ofEpochSecond (ordered-long (read-u64 bs i))
                                      (read-u32 bs (+ i 8))))
      (throw (ex-info (str "Unknown key tag 0x" (Integer/toHexString (int tag)))
                      {:type :konserve-lmdb/bad-key :tag tag})))))

(defn decode
  "Inverse of `encode`."
  [^bytes bs]
  (decode-at* bs 0 (long-array 1)))

;;; Store keys: the tuple wrapper and the optional version slot

(defn store-key
  "Mode A store key for user key `k`: no version slot."
  ^bytes [k]
  (let [out (ByteArrayOutputStream. 32)]
    (.write out tag-vector)
    (encode-into! out k)
    (.write out terminator)
    (.toByteArray out)))

(defn versioned-key
  "Mode B store key for `k` at version coordinate `seq-no`.

   `seq-no` is the store's version coordinate, a 64-bit HYBRID LOGICAL CLOCK
   allocated inside the write transaction (see `store/next-sequence!`). It is
   order-preserving here (`ordered-long`), so versions of `k` sort by time. A
   bare wall clock could not be used -- two writes to one key in the same
   millisecond would produce the IDENTICAL key and the second would overwrite
   the first, and a skewed clock could place a later write at an earlier
   position -- but the HLC's logical low bits and monotonic advance remove both
   hazards while keeping the wall-clock meaning in the high bits."
  ^bytes [k ^long seq-no]
  (let [out (ByteArrayOutputStream. 40)]
    (.write out tag-vector)
    (encode-into! out k)
    (.write out version-slot)
    (write-u64! out (ordered-long seq-no))
    (.write out terminator)
    (.toByteArray out)))

(defn group-prefix
  "The bytes every store key for `k` starts with: 0x2A enc(k).

   The byte following this prefix is 0x00 for a mode-A entry and 0x20 for a
   version, and nothing else -- that is the tag invariant."
  ^bytes [k]
  (let [out (ByteArrayOutputStream. 32)]
    (.write out tag-vector)
    (encode-into! out k)
    (.toByteArray out)))

(defn group-upper-bound
  "Exclusive upper bound for `k`'s group: 0x2A enc(k) 0x21.

   Seek here and step back to reach k's newest version. NOT
   `(versioned-key k Long/MAX_VALUE)` -- that collides with a real version at
   that sequence, and MDB_PREV then returns the SECOND-newest."
  ^bytes [k]
  (let [p (group-prefix k)
        out (ByteArrayOutputStream. (inc (alength p)))]
    (.write out p 0 (alength p))
    (.write out (inc version-slot))
    (.toByteArray out)))

(defn pin-seek-key
  "Seek key for reading `k` as of `pin`: the version key plus a trailing 0x01.

   MDB_SET_RANGE stops ON an exact match, so seeking the bare version key and
   stepping back yields the newest version STRICTLY OLDER than `pin`. That
   implements `newest < P` while the collection rule implements `newest <= W`,
   so GC would keep the version the read ignores and delete the one it needs.
   0x01 is one above the terminator, so this stays inside the group without a
   `pin+1` overflow at Long/MAX_VALUE."
  ^bytes [k ^long pin]
  (let [^bytes v (versioned-key k pin)
        out (ByteArrayOutputStream. (inc (alength v)))]
    (.write out v 0 (alength v))
    (.write out 0x01)
    (.toByteArray out)))

(defn in-group?
  "Does a store key landed on by a seek belong to `k`'s group?

   Required after seek-then-step-back: for a key with no entries, MDB_PREV lands
   on the PREVIOUS user key's newest version, which would otherwise be returned
   as k's value with no error and no nil."
  [^bytes landed ^bytes prefix]
  (let [n (alength prefix)]
    (and (> (alength landed) n)
         (loop [i 0] (cond (= i n) true
                           (= (aget landed i) (aget prefix i)) (recur (inc i))
                           :else false))
         (let [b (bit-and (aget landed n) 0xff)]
           (or (= b terminator) (= b version-slot))))))

(defn tuple-prefix
  "Byte prefix shared by every store key whose user key is a tuple starting with
   `elems`.

   The string terminator is what makes this EXACT rather than approximate:
   `[\"user\"]` encodes to `... 26 'user' 00`, and `[\"users\" 1]` has `73` where
   that `00` sits, so it falls outside the range instead of matching. Without
   the terminator a prefix scan for `user` would also return `users`."
  ^bytes [elems]
  (let [out (ByteArrayOutputStream. 32)]
    (.write out tag-vector)   ; the store key's own tuple wrapper
    (.write out tag-vector)   ; the user key, itself a tuple
    (doseq [e elems] (encode-into! out e))
    (.toByteArray out)))

(defn prefix-upper-bound
  "Exclusive upper bound for a byte prefix: increment the last byte that is not
   0xFF and drop everything after it.

   Nil when every byte is 0xFF, meaning the range runs to the end of the
   keyspace -- there is no larger prefix."
  [^bytes p]
  (loop [i (dec (alength p))]
    (cond
      (neg? i) nil
      (= 0xFF (bit-and (aget p i) 0xff)) (recur (dec i))
      :else (let [out (byte-array (inc i))]
              (System/arraycopy p 0 out 0 (inc i))
              (aset out i (unchecked-byte (inc (bit-and (aget p i) 0xff))))
              out))))

(defn store-key->user-key
  "Recover the user key from a store key, ignoring any version slot.

   THE HOT PATH OF EVERY ORDERED READ. `scan`, `scan-keys`, `project`, `fold`
   and `-keys` all call it once per row, and a `:key-pred` calls it once per row
   whether or not the row is selected. It is why the decoder above passes its
   position in a cell instead of returning it."
  [^bytes bs]
  (decode-at* bs 1 (long-array 1)))

(defn versioned?
  "Does this store key carry a version slot? `prefix` is `k`'s group prefix."
  [^bytes bs ^bytes prefix]
  (= version-slot (bit-and (aget bs (alength prefix)) 0xff)))

(defn store-key-seq
  "The sequence number in a versioned store key. Nil for a mode-A entry, which
   sorts below every version and is therefore version -infinity."
  [^bytes bs ^bytes prefix]
  (when (versioned? bs prefix)
    (ordered-long (read-u64 bs (inc (alength prefix))))))
