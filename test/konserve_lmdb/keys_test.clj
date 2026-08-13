(ns konserve-lmdb.keys-test
  "Property tests for the order-preserving key encoding.

   These are the deliverable of format-v2 phase 1, not the encoder. A subtly
   wrong escape or tag does not throw -- it produces a range scan that silently
   returns the wrong set."
  (:require [clojure.test :refer [deftest testing is]]
            [konserve-lmdb.keys :as kk]))

(defn cmp-bytes
  "Unsigned byte comparison -- what LMDB's default comparator does."
  ^long [^bytes a ^bytes b]
  (let [n (min (alength a) (alength b))]
    (loop [i 0]
      (cond
        (= i n) (compare (alength a) (alength b))
        (not= (bit-and (aget a i) 0xff) (bit-and (aget b i) 0xff))
        (compare (bit-and (aget a i) 0xff) (bit-and (aget b i) 0xff))
        :else (recur (inc i))))))

(defn- lexicographic
  "Element-wise comparison, shorter-is-less on a tie.

   NOT Clojure's `compare` on vectors, which compares COUNT FIRST --
   `(compare [97 0] [98])` is 1 even though [97 0] is lexicographically
   smaller. Length-before-content is exactly the v1 defect this encoding
   removes, so using it as the reference order would assert the bug."
  ^long [a b]
  (let [n (min (count a) (count b))]
    (loop [i 0]
      (cond
        (= i n)                    (compare (count a) (count b))
        (not= (nth a i) (nth b i)) (compare (nth a i) (nth b i))
        :else                      (recur (inc i))))))

(defn codepoint-compare
  "Codepoint order -- what UTF-8 byte order gives. NOT String.compareTo, which
   is UTF-16 code-unit order and disagrees on supplementary characters."
  ^long [^String a ^String b]
  (lexicographic (vec (.toArray (.codePoints a)))
                 (vec (.toArray (.codePoints b)))))

(defn- order-preserved?
  "Does encoded byte order match `natural` order over `xs`?"
  [xs natural]
  (let [xs (vec (distinct xs))]
    (= (vec (sort-by identity natural xs))
       (vec (sort-by #(kk/encode %) cmp-bytes xs)))))

;;; Round trip

(deftest round-trip-scalars
  (doseq [x [nil true false
             0 1 -1 5 -5 1000 -1000 Long/MAX_VALUE Long/MIN_VALUE
             0.0 1.5 -1.5 1e300 -1e300 Double/MIN_VALUE
             Double/MAX_VALUE Double/POSITIVE_INFINITY Double/NEGATIVE_INFINITY
             "" "a" "hello" "a b" "ü" "日本"
             :a :foo/bar :a.b.c/d 'sym 'ns/sym
             #uuid "550e8400-e29b-41d4-a716-446655440000"]]
    (is (= x (kk/decode (kk/encode x))) (str "round trip " (pr-str x)))))

(deftest round-trip-embedded-nul
  (let [nul (str (char 0))]
    (doseq [s ["" nul (str "a" nul) (str nul "a") (str "a" nul "b")
               (str nul nul) (str "a" nul nul "b") (str "a" nul "b" nul "c")]]
      (is (= s (kk/decode (kk/encode s)))
          (str "NUL round trip " (pr-str s))))))

(deftest round-trip-nested
  (doseq [x [[] [1] [1 2 3] ["a" :b 'c] [[1] [2]] [[["deep"]]]
             [nil true false] [1 "a" :b [2 "c"]]
             [#uuid "550e8400-e29b-41d4-a716-446655440000" 1.5]]]
    (is (= x (kk/decode (kk/encode x))) (str "round trip " (pr-str x)))))

(deftest round-trip-astral
  ;; supplementary-plane characters -- the case BMP-only test data misses
  (doseq [s ["𐀀" "a😀b" "􏿿"]]
    (is (= s (kk/decode (kk/encode s))) (str "astral round trip " (pr-str s)))))

;;; Order preservation

(deftest order-longs
  (is (order-preserved?
       [Long/MIN_VALUE -1000000 -1000 -5 -1 0 1 5 1000 1000000 Long/MAX_VALUE]
       compare)))

(deftest order-longs-random
  (is (order-preserved? (repeatedly 3000 #(- (rand-int 2000000000) 1000000000))
                        compare))
  (is (order-preserved? (repeatedly 3000 #(long (- (rand Long/MAX_VALUE)
                                                   (/ Long/MAX_VALUE 2))))
                        compare)))

(deftest order-doubles
  (is (order-preserved?
       [Double/NEGATIVE_INFINITY -1e300 -1.5 -1.0 -0.5 0.0 0.5 1.0 1.5 1e300
        Double/POSITIVE_INFINITY]
       compare))
  (is (order-preserved? (repeatedly 2000 #(- (rand 1e6) 5e5)) compare)))

(deftest order-strings
  ;; prefix relationships and embedded NUL, which is where the escape shows up
  (let [nul (str (char 0))]
    (is (order-preserved?
         ["" "a" "aa" "aaa" "ab" "b" "z" "zz" "a b" "abc" "z9"
          (str "a" nul) (str "a" nul "b") nul]
         codepoint-compare))))

(deftest order-strings-random
  (is (order-preserved?
       (repeatedly 3000 #(apply str (repeatedly (rand-int 6)
                                                (fn [] (char (rand-int 300))))))
       codepoint-compare)))

(deftest order-strings-astral
  ;; The property is CODEPOINT order, not String.compareTo order. These differ:
  ;; U+10000 sorts after U+E000 by codepoint and before it by compareTo.
  (let [xs ["" "𐀀" "a" "�"]]
    (is (order-preserved? xs codepoint-compare))
    (is (not= (sort xs) (sort-by identity codepoint-compare xs))
        "if these agree the test data no longer exercises the distinction")))

(deftest order-uuids
  (is (order-preserved? (repeatedly 2000 #(java.util.UUID/randomUUID)) compare)))

(deftest order-tuples
  (testing "tuples order LEXICOGRAPHICALLY, which is what makes prefix scans work"
    ;; Stated as an explicit expected order rather than via Clojure's `compare`,
    ;; which is length-first on vectors and so disagrees: it puts ["b"] before
    ;; ["a" "a"]. Lexicographic is the contract here.
    (let [expected [[] ["a"] ["a" "a"] ["a" "b"] ["a" "b" "a"] ["b"] ["b" "a"]]]
      (is (= expected (sort-by #(kk/encode %) cmp-bytes (shuffle expected))))))
  (testing "homogeneous numeric tuples"
    (let [expected [[] [1] [1 1] [1 2] [2] [2 1]]]
      (is (= expected (sort-by #(kk/encode %) cmp-bytes (shuffle expected))))))
  (testing "elements group by type tag, so all longs precede all strings"
    (let [expected [[1] [2] ["a"] ["b"]]]
      (is (= expected (sort-by #(kk/encode %) cmp-bytes (shuffle expected)))))))

;;; The tag invariant: no encoding may begin with a byte <= 0x20

(deftest tag-invariant
  (doseq [x [nil true false 0 -1 1.5 "" "a" :k 'sym
             #uuid "550e8400-e29b-41d4-a716-446655440000" [] [1 2]]]
    (let [b (bit-and (aget (kk/encode x) 0) 0xff)]
      (is (> b 0x20)
          (str (pr-str x) " encodes with a leading byte 0x"
               (Integer/toHexString b) " <= 0x20, which breaks group "
               "contiguity")))))

;;; Group contiguity -- the property everything downstream rests on

(defn- group-contiguous?
  "For each key, do all its store keys form an unbroken run once sorted?"
  [ks seqs]
  (let [entries (mapcat (fn [k]
                          (cons {:k k :bytes (kk/store-key k)}
                                (map (fn [s] {:k k :bytes (kk/versioned-key k s)}) seqs)))
                        ks)
        sorted (sort-by :bytes cmp-bytes entries)
        runs (map first (partition-by :k sorted))]
    (= (count runs) (count (distinct (map :k entries))))))

(deftest contiguity-basic
  (is (group-contiguous? ["a" "aa" "ab" "b" "a b" (str "a" (char 0)) "" "z"]
                         [1 1000 Long/MAX_VALUE Long/MIN_VALUE])))

(deftest contiguity-tuples
  ;; the FDB null-tag counterexample: ["a" nil] must not land inside ["a"]'s run
  (is (group-contiguous? [["a"] ["a" nil] ["a" 1] ["a" nil 1000] [] ["b"] ["a" "b"]]
                         [1 1000 Long/MAX_VALUE])))

(deftest contiguity-mixed-types
  (is (group-contiguous? [nil true false 0 -1 1.5 "a" :a 'a ["a"]
                          #uuid "550e8400-e29b-41d4-a716-446655440000"]
                         [1 1000])))

(deftest contiguity-random
  (let [rand-key (fn [] (rand-nth [(rand-int 100)
                                   (apply str (repeatedly (rand-int 4)
                                                          #(char (+ 97 (rand-int 3)))))
                                   (keyword (str "k" (rand-int 20)))
                                   [(rand-int 5) (rand-int 5)]
                                   nil true]))]
    (is (group-contiguous? (distinct (repeatedly 1500 rand-key))
                           [1 42 Long/MAX_VALUE]))))

;;; Store-key helpers

(deftest mode-a-sorts-below-every-version
  (doseq [k ["a" 1 :kw ["a" 1] nil]]
    (let [a (kk/store-key k)]
      (doseq [s [Long/MIN_VALUE -1 0 1 Long/MAX_VALUE]]
        (is (neg? (cmp-bytes a (kk/versioned-key k s)))
            (str "mode-A entry for " (pr-str k) " must sort below version " s))))))

(deftest upper-bound-is-above-every-version
  (doseq [k ["a" 1 :kw ["a" 1]]]
    (let [ub (kk/group-upper-bound k)]
      (is (pos? (cmp-bytes ub (kk/store-key k))))
      (doseq [s [Long/MIN_VALUE 0 1000 Long/MAX_VALUE]]
        (is (pos? (cmp-bytes ub (kk/versioned-key k s)))
            (str "upper bound must exceed version " s))))))

(deftest pin-seek-is-above-its-own-version
  ;; the off-by-one fix: seeking [k pin] alone stops ON the match
  (doseq [k ["a" ["x" 1]]]
    (doseq [p [Long/MIN_VALUE 0 1000 Long/MAX_VALUE]]
      (is (pos? (cmp-bytes (kk/pin-seek-key k p) (kk/versioned-key k p))))
      (when (< p Long/MAX_VALUE)
        (is (neg? (cmp-bytes (kk/pin-seek-key k p) (kk/versioned-key k (inc p))))
            "pin seek must not skip past the next version")))))

(deftest in-group-rejects-neighbours
  (doseq [k ["bbb" 5 :mid]]
    (let [p (kk/group-prefix k)]
      (is (kk/in-group? (kk/store-key k) p))
      (is (kk/in-group? (kk/versioned-key k 1) p))
      (doseq [other ["bbb2" "aaa" "ccc" 6 4 :other ["bbb"]]]
        (when (not= other k)
          (is (not (kk/in-group? (kk/store-key other) p))
              (str (pr-str other) " must not read as a member of "
                   (pr-str k) "'s group"))
          (is (not (kk/in-group? (kk/versioned-key other 1) p))))))))

(deftest store-key-round-trip
  (doseq [k [nil true 0 -5 1.5 "a" "a b" :kw 'sym ["a" 1 :b]
             #uuid "550e8400-e29b-41d4-a716-446655440000"]]
    (is (= k (kk/store-key->user-key (kk/store-key k))))
    (is (= k (kk/store-key->user-key (kk/versioned-key k 42))))))

(deftest sequence-recovery
  (doseq [k ["a" ["x" 1]]]
    (let [p (kk/group-prefix k)]
      (is (nil? (kk/store-key-seq (kk/store-key k) p))
          "a mode-A entry has no sequence: it is version -infinity")
      (doseq [s [Long/MIN_VALUE -1 0 1 42 Long/MAX_VALUE]]
        (is (= s (kk/store-key-seq (kk/versioned-key k s) p)))))))

;;; Rejections

(deftest rejects-unorderable
  (testing "NaN has no position"
    (is (thrown? clojure.lang.ExceptionInfo (kk/encode Double/NaN))))
  (testing "still-unorderable types fail loudly rather than encode wrongly"
    (doseq [x [{:a 1} #{1 2} 1/3 \x (biginteger 5)]]
      (is (thrown? clojure.lang.ExceptionInfo (kk/encode x))
          (str (pr-str x) " should be refused")))))

(deftest date-and-instant-are-time-ordered
  (testing "round-trip, with nanosecond precision kept on Instant"
    (let [d (java.util.Date. 1786598864206)
          i (java.time.Instant/ofEpochSecond 1786598864 500000000)]
      (is (= d (kk/decode (kk/encode d))))
      (is (= i (kk/decode (kk/encode i))))
      (is (= 500000000 (.getNano ^java.time.Instant (kk/decode (kk/encode i)))))))
  (testing "byte order equals time order, including pre-1970 and sub-second"
    (let [ubcmp (fn [^bytes a ^bytes b]
                  (let [n (min (alength a) (alength b))]
                    (loop [k 0]
                      (if (< k n)
                        (let [c (- (bit-and (aget a k) 0xff) (bit-and (aget b k) 0xff))]
                          (if (zero? c) (recur (inc k)) c))
                        (- (alength a) (alength b))))))
          dates (map #(java.util.Date. (long %)) [-1000000000000 -1 0 1 1000 9999999999999])
          insts (map #(java.time.Instant/ofEpochSecond (long (first %)) (long (second %)))
                     [[-100 0] [-1 999999999] [0 0] [0 1] [1 0] [1786598864 5]])
          by-bytes #(map vec (sort ubcmp (map kk/encode %)))
          by-value #(map vec (map kk/encode (sort %)))]
      (is (= (by-bytes dates) (by-value dates)) "dates sort by time")
      (is (= (by-bytes insts) (by-value insts)) "instants sort by time"))))

(deftest rejects-corrupt
  (is (thrown? clojure.lang.ExceptionInfo (kk/decode (byte-array [0x7F]))))
  (is (thrown? clojure.lang.ExceptionInfo (kk/decode (byte-array [kk/tag-string 0x61])))))

;;; The decoder's tableswitch

(deftest tags-are-contiguous-from-0x21
  (testing "`decode-at*` dispatches on LITERAL tag bytes, because `case` needs
            compile-time constants and a `^:const` var is inlined by the
            analyzer -- too late for it. That duplicates the tag table inside
            the decoder, so pin the table here: this is the test that fails if
            a tag is ever renumbered and the decoder's `case` is not updated
            with it."
    (is (= [0x21 0x22 0x23 0x24 0x25 0x26 0x27 0x28 0x29 0x2A 0x2B 0x2C]
           [kk/tag-nil kk/tag-false kk/tag-true kk/tag-long kk/tag-double
            kk/tag-string kk/tag-keyword kk/tag-symbol kk/tag-uuid
            kk/tag-vector kk/tag-date kk/tag-instant])
        "contiguous from 0x21, which is also what makes the dispatch a
         tableswitch rather than a chain of comparisons")))

(deftest nul-strings-do-not-shift-what-follows-them
  (testing "`read-escaped` now SCANS for the terminator and builds the string
            from the byte range in one go, taking the unescaping path only when
            a literal NUL is actually present. `round-trip-embedded-nul` above
            covers the string itself; what it cannot catch is the POSITION
            handed back, because a lone string has nothing after it. Get the
            escape width wrong and every later tuple component shifts -- which
            decodes to a plausible wrong key rather than erroring."
    (let [nul (str (char 0))]
      (doseq [s ["" nul (str "a" nul) (str nul "a") (str "a" nul "b")
                 (str nul nul) (str nul "a" nul "b" nul)]]
        (is (= ["x" s 7 :end] (kk/store-key->user-key (kk/store-key ["x" s 7 :end])))
            (str "components after " (pr-str s) " must still decode"))))))
