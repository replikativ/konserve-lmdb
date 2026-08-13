(ns konserve-lmdb.metadata-test
  "Reading `:meta` without reading the value, and enumerating a whole store.

   `-keys` is konserve's GC path -- `konserve.gc/sweep!` is `k/keys` then
   `multi-dissoc` -- and it changed shape twice over: it now walks the store in
   CHUNKS rather than materialising every key at once, and it reads metadata by
   NAVIGATING to `:meta` rather than decoding the document that follows it.

   Both changes have failure modes the old shape did not have. Chunking can drop
   or duplicate entries at a boundary, which 20-key tests never reach. Navigation
   can silently disagree with the decoder -- that whole class is why boring grew
   `nav-conformance` -- and here it would surface as GC seeing the wrong set. So
   every assertion below compares against a FULL DECODE of the same blob rather
   than against a literal, and the stores are sized to cross the 512-entry chunk
   boundary."
  (:require [clojure.test :refer [deftest is testing]]
            [konserve.core :as k]
            [konserve-lmdb.store :as s]
            [konserve-lmdb.native :as n]
            [konserve-lmdb.keys :as kk]
            [boring.core :as boring])
  (:import [java.io File]
           [java.util UUID]))

(defn- tmp-path [] (str "/tmp/klmdb-meta-" (UUID/randomUUID)))

(defn- delete-dir [^File dir]
  (when (.exists dir)
    (doseq [^File f (.listFiles dir)] (.delete f))
    (.delete dir)))

(defmacro with-store [[sym & opts] & body]
  `(let [path# (tmp-path)
         ~sym (s/connect-store path# ~@opts)]
     (try ~@body
          (finally (s/release-store ~sym) (delete-dir (File. ^String path#))))))

;; Over the 512-entry chunk size, so a scan has to stitch and every boundary
;; case is actually reached rather than argued about.
(def ^:private n-keys 1300)

(defn- big [i]
  {:id i :body (vec (range (* 100 (inc (mod (long i) 20))))) :tag (str "doc-" i)})

(defn- small [i] {:id i :name (str "user-" i)})

(defn- mixed [i] (if (zero? (mod (long i) 7)) (big i) (small i)))

(defn- decoded-meta
  "`:meta` the slow, unambiguous way: fetch the blob and decode all of it.

   The reference every fast path is checked against."
  [store key]
  (let [bs (#'s/current-value-bytes store key)]
    (:meta (#'s/store-decode store bs))))

(defn- fill! [store f n]
  (doseq [i (range n)] (k/assoc store [:u i] (f i) {:sync? true}))
  store)

;;; -keys

(deftest keys-crosses-chunk-boundaries
  (testing "every key exactly once, whatever the chunking. The old -keys built
            one vector of every key in the store and could not get this wrong;
            the chunked scan resumes from the last key seen, and an off-by-one
            there either repeats an entry or skips one."
    (doseq [nav? [true false]]
      (with-store [store :navigable? nav?]
        (fill! store mixed n-keys)
        (let [ks (map :key (k/keys store {:sync? true}))]
          (is (= n-keys (count ks)) (str "navigable? " nav? ": no entry lost"))
          (is (= n-keys (count (set ks))) (str "navigable? " nav? ": none repeated"))
          (is (= (set (map (fn [i] [:u i]) (range n-keys))) (set ks))))))))

(deftest keys-metadata-agrees-with-a-full-decode
  (testing "navigating to :meta must answer exactly as decoding the whole blob.
            This is the conformance check: a navigator that disagrees with its
            decoder is worse than a slow one, because GC believes it."
    (with-store [store :navigable? true]
      (fill! store mixed n-keys)
      (let [by-key (into {} (map (juxt :key identity)) (k/keys store {:sync? true}))]
        (is (= n-keys (count by-key)))
        (doseq [i (range 0 n-keys 11)]                  ; sampled: 1300 decodes is slow
          (let [key [:u i]
                m (decoded-meta store key)
                entry (get by-key key)]
            (is (= (:type m) (:type entry)) (str "type at " key))
            (is (= (:last-write m) (:last-write entry)) (str ":last-write at " key))
            (is (= key (:key entry)))))))))

(deftest keys-reports-nothing-for-an-empty-store
  (with-store [store :navigable? true]
    (is (= [] (k/keys store {:sync? true}))
        "the format marker lives in the reserved space and must not be listed")))

(deftest keys-excludes-the-reserved-space
  (testing "the format marker and the sequence counter are excluded by the scan
            BOUND rather than by a predicate over rows already read, so a
            reserved key must never reach the decoder -- where it would throw
            rather than be filtered."
    (with-store [store :navigable? true :versioned? true]
      (fill! store small 20)
      (let [raw (count (n/lmdb-keys (:env store)))
            listed (count (k/keys store {:sync? true}))]
        (is (> raw listed) "the store really does hold reserved keys")
        (is (= 20 listed))))))

;;; -get-meta

(deftest get-meta-agrees-with-a-full-decode
  (testing "on both encodings, and on documents big enough that reading the
            value would dominate -- which is the case the fast path exists for."
    (doseq [nav? [true false]]
      (with-store [store :navigable? nav?]
        (doseq [i (range 40)] (k/assoc store [:u i] (big i) {:sync? true}))
        (doseq [i (range 0 40 3)]
          (let [key [:u i]]
            (is (= (decoded-meta store key)
                   (k/get-meta store key nil {:sync? true}))
                (str "navigable? " nav? " at " key))))))))

(deftest get-meta-is-absent-for-an-unknown-key
  (with-store [store :navigable? true]
    (k/assoc store :a 1 {:sync? true})
    (is (nil? (k/get-meta store :missing nil {:sync? true})))))

(deftest metadata-survives-a-value-that-looks-like-metadata
  (testing "navigation walks the envelope by key, not by position, so a value
            that itself contains a :meta entry must not be mistaken for the
            envelope's own."
    (with-store [store :navigable? true]
      (k/assoc store :a {:meta {:key [:decoy] :type :nope} :value :decoy}
               {:sync? true})
      (let [m (k/get-meta store :a nil {:sync? true})]
        (is (= :a (:key m)) "the envelope's key, not the decoy's")
        (is (= :edn (:type m)))
        (is (= (decoded-meta store :a) m))))))

;;; Mixed formats

(deftest metadata-reads-across-both-encodings-in-one-store
  (testing "a store holds a mix indefinitely -- stringref blobs written before
            it became navigable cannot be navigated at all, and must fall back
            to a decode rather than raise. Formats are a per-blob fact."
    (let [path (tmp-path)]
      (try
        (let [plain (s/connect-store path)]                     ; stringref
          (doseq [i (range 30)] (k/assoc plain [:u i] (big i) {:sync? true}))
          (s/release-store plain))
        (let [store (s/connect-store path :navigable? true)]    ; now navigable
          (try
            (doseq [i (range 30 60)] (k/assoc store [:u i] (big i) {:sync? true}))
            (is (= 60 (count (k/keys store {:sync? true})))
                "both encodings enumerate")
            (doseq [i [0 15 29 30 45 59]]
              (is (= (decoded-meta store [:u i])
                     (k/get-meta store [:u i] nil {:sync? true}))
                  (str "metadata agrees at " i)))
            (finally (s/release-store store))))
        (finally (delete-dir (File. ^String path)))))))

;;; Versioned mode

(deftest versioned-keys-dedupes-across-chunk-boundaries
  (testing "a version group can straddle a chunk edge, so dedupe runs over the
            FLATTENED entry seq rather than per chunk. With three versions each
            and 1300 keys the groups land on boundaries repeatedly."
    (with-store [store :navigable? true :versioned? true]
      (dotimes [pass 3]
        (doseq [i (range n-keys)] (k/assoc store [:u i] {:id i :pass pass} {:sync? true})))
      (let [ks (map :key (k/keys store {:sync? true}))]
        (is (= n-keys (count ks)) "each key once, not once per version")
        (is (= n-keys (count (set ks))))
        (is (= {:id 7 :pass 2} (k/get store [:u 7] nil {:sync? true}))
            "the newest version is the one that survives")))))

(deftest versioned-keys-hides-tombstones-across-chunk-boundaries
  (testing "a tombstone IS a zero-length value, so the versioned path keeps
            reading values -- and must drop the key whose NEWEST version is a
            tombstone, wherever the chunk edges happen to fall."
    (with-store [store :navigable? true :versioned? true]
      (doseq [i (range n-keys)] (k/assoc store [:u i] {:id i} {:sync? true}))
      (doseq [i (range 0 n-keys 2)] (k/dissoc store [:u i] {:sync? true}))
      (let [ks (set (map :key (k/keys store {:sync? true})))]
        (is (= (count (range 1 n-keys 2)) (count ks)))
        (is (= (set (map (fn [i] [:u i]) (range 1 n-keys 2))) ks)
            "exactly the keys that were not deleted")))))

(deftest versioned-keys-metadata-agrees-with-a-full-decode
  (with-store [store :navigable? true :versioned? true]
    (doseq [i (range 60)] (k/assoc store [:u i] (big i) {:sync? true}))
    (doseq [i (range 0 60 2)] (k/assoc store [:u i] (big (+ i 1000)) {:sync? true}))
    (let [by-key (into {} (map (juxt :key identity)) (k/keys store {:sync? true}))]
      (doseq [i (range 0 60 5)]
        (let [key [:u i]]
          (is (= (:last-write (decoded-meta store key))
                 (:last-write (get by-key key)))
              (str ":last-write of the NEWEST version at " key)))))))

;;; The layout itself

(deftest v3-blob-is-a-header-then-two-items
  (testing "the whole design in one assertion. A v3 blob is
            `<0x1C><meta-len:u32><meta item><value item>`, so BOTH items are
            reachable in constant time -- which a two-entry CBOR map cannot do,
            because one entry always has to be walked past to reach the other.

            This replaces `meta-is-the-first-key-on-the-wire`, which pinned the
            v2 luck that `:meta` happened to be written first."
    (with-store [store :navigable? true]
      (k/assoc store :a {:big (vec (range 5000))} {:sync? true})
      (let [bs (#'s/current-value-bytes store :a)
            opts (assoc (#'s/boring-opts store) :stringref false)
            ml (bit-or (bit-shift-left (bit-and (aget ^bytes bs 1) 0xff) 24)
                       (bit-shift-left (bit-and (aget ^bytes bs 2) 0xff) 16)
                       (bit-shift-left (bit-and (aget ^bytes bs 3) 0xff) 8)
                       (bit-and (aget ^bytes bs 4) 0xff))]
        (is (= 0x1C (bit-and (aget ^bytes bs 0) 0xff))
            "opens with the reserved CBOR initial byte, not a map head")
        (is (= (k/get-meta store :a nil {:sync? true})
               (boring/decode-at bs 5 opts))
            "the metadata is one whole item at a fixed offset")
        (is (= {:big (vec (range 5000))}
               (boring/decode-at bs (+ 5 ml) opts))
            "and the value is one whole item at the offset the header states")
        (is (= (alength ^bytes bs) (+ 5 ml (alength ^bytes (boring/encode {:big (vec (range 5000))} opts))))
            "with nothing between or after them")))))

(deftest v3-tag-cannot-collide-with-a-stored-value
  (testing "0x1C is major type 0 with additional information 28, which RFC 8949
            RESERVES -- so it cannot begin any well-formed CBOR item, and no
            bare value a user stores can be mistaken for a v3 header. This is
            what `legacy-map-tag` could not offer: that one rests on `a konserve
            value is always a map`, which a bare-value layout would retire."
    (with-store [store :navigable? true]
      ;; 12 is the value that WOULD collide under the legacy discriminator,
      ;; which reads byte 0 == 0x0C. Indexed keys, because a map is not an
      ;; order-encodable key component.
      (doseq [[i v] (map-indexed vector
                                 [12 0 255 -1 "x" :k [] {} nil true
                                  (vec (range 100)) {:a 1}])]
        (k/assoc store [:v i] v {:sync? true})
        (is (= v (k/get store [:v i] nil {:sync? true}))
            (str "round trip " (pr-str v))))
      (is (thrown? clojure.lang.ExceptionInfo
                   (boring/decode (byte-array [0x1C 0x00 0x00 0x00 0x00])))
          "and boring itself refuses the byte as an item"))))

;;; Blobs that cannot be navigated

(deftest stringref-rows-are-answered-not-refused
  (testing "I had this backwards. `boring.nav` DOES navigate a stringref item:
            the cursor stands on a tag it has no view for, falls back to
            realising it, and returns the right value -- including for a field
            whose payload is itself a stringref REFERENCE. Verified against a
            real blob written before the store was navigable.

            So the guard I added refused rows boring answers correctly. It is
            gone: `project` navigates them (slowly, via that fallback) and
            `project-reduce` realises the item and reads the path out of the
            value. Correct beats a refusal here, because a store holds a mix of
            encodings indefinitely and the caller did not choose which rows are
            old."
    (let [path (tmp-path)]
      (try
        (let [old (s/connect-store path :navigable? false)]
          (k/assoc old :old {:v 1 :w "alexander" :x "alexander"} {:sync? true})
          (s/release-store old))
        (let [store (s/connect-store path :navigable? true)]
          (try
            (k/assoc store :new {:v 2 :w "beta" :x "beta"} {:sync? true})
            (is (= {:v 1 :w "alexander" :x "alexander"}
                   (k/get store :old nil {:sync? true})))
            (testing "project answers the stringref row"
              (is (= #{[:old "alexander"] [:new "beta"]}
                     (set (s/project store {} [:w])))))
            (testing "including a field stored as a REFERENCE, not a literal"
              (is (= #{[:old "alexander"] [:new "beta"]}
                     (set (s/project store {} [:x])))))
            (testing "and project-reduce does too"
              (is (= #{"alexander" "beta"}
                     (s/project-reduce store {:keys? false} [[:x]]
                                       (fn [acc [v]] (conj acc v)) #{}))))
            (testing "an absent path is still not-found, not an error"
              (is (= #{:none} (s/project-reduce store {:keys? false} [[:nope]]
                                                (fn [acc [v]] (conj acc v)) #{} :none))))
            (finally (s/release-store store))))
        (finally (delete-dir (File. ^String path)))))))

(deftest an-integer-step-is-a-key-on-a-map-and-a-position-on-an-array
  (testing "boring's cursor has always got this right; both of konserve-lmdb's
            own walkers got it wrong, in opposite directions. `project` used
            `nth` for integer steps -- a workaround for cursor behaviour that no
            longer exists -- so it reported a present integer KEY absent.
            `project-reduce` read `headArgAt` on a map head as an entry count
            and indexed positionally through alternating key/value slots, so it
            returned the first VALUE: \"a\" where the truth is \"b\". A silently
            wrong value, not a miss."
    (with-store [store :navigable? true]
      (k/assoc store :m {0 "a" 1 "b"} {:sync? true})
      (k/assoc store :v {:xs [10 20 30]} {:sync? true})
      (testing "integer key into a map"
        (is (= [[:m "b"]] (vec (s/project store {:from :m :to :m :to-inclusive? true} [1]))))
        (is (= ["b"] (s/project-reduce store {:from :m :to :m :to-inclusive? true
                                              :keys? false}
                                       [[1]] (fn [a [v]] (conj a v)) []))))
      (testing "integer index into an array, which must still work"
        (is (= [[:v 20]] (vec (s/project store {:from :v :to :v :to-inclusive? true}
                                         [:xs 1]))))
        (is (= [30] (s/project-reduce store {:from :v :to :v :to-inclusive? true
                                             :keys? false}
                                      [[:xs 2]] (fn [a [v]] (conj a v)) []))))
      (testing "and both agree with a full decode"
        (is (= (get-in (k/get store :m nil {:sync? true}) [1])
               (second (first (s/project store {:from :m :to :m :to-inclusive? true} [1])))))))))

(deftest a-damaged-row-names-itself
  (testing "every other read path wraps its decode and reports the key. `-keys`
            did not, so one corrupt blob failed the WHOLE enumeration with a
            bare byte-offset message -- and `-keys` is konserve's GC path, so
            the store became un-enumerable and un-collectable with nothing
            saying which row to remove."
    (with-store [store :navigable? true]
      (doseq [i (range 10)] (k/assoc store [:u i] {:n i} {:sync? true}))
      ;; truncate one blob to a header that promises more than is there
      (n/lmdb-put (:env store) (kk/store-key [:u 4])
                  (byte-array [(unchecked-byte 0x1C) 0 0 0 (unchecked-byte 200)]))
      (let [e (try (k/keys store {:sync? true}) nil (catch Exception e e))]
        (is (some? e) "the damaged row must be reported, not skipped")
        (is (= :konserve-lmdb/undecodable-value (:type (ex-data e))))
        (is (= [:u 4] (:key (ex-data e))) "and it says WHICH row")))))
