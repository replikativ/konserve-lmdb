(ns konserve-lmdb.store-test
  "Tests for direct LMDB store (bypasses DefaultStore)."
  (:require [clojure.test :refer [deftest is testing use-fixtures]]
            [konserve.core :as k]
            [konserve.secret :as secret]
            [konserve.store :as store]
            [konserve.utils :as utils]
            [konserve-lmdb.store :as s]
            [konserve-lmdb.native :as n]
            [konserve-lmdb.buffer :as buf]
            [boring.core :as boring])
  (:import [java.io File]
           [java.nio ByteBuffer]
           [java.util UUID]))

(def ^:dynamic *test-store* nil)
(def ^:dynamic *test-path* nil)

(defn delete-dir [^File dir]
  (when (.exists dir)
    (doseq [f (.listFiles dir)]
      (.delete f))
    (.delete dir)))

(defn with-store [f]
  (let [path (str "/tmp/konserve-lmdb-store-test-" (UUID/randomUUID))]
    (try
      (let [store (s/connect-store path)]
        (binding [*test-store* store
                  *test-path* path]
          (f)))
      (finally
        (delete-dir (File. path))))))

(use-fixtures :each with-store)

(deftest test-basic-get-assoc
  (testing "Basic get and assoc"
    (is (nil? (k/get *test-store* :foo nil {:sync? true})))
    (k/assoc *test-store* :foo {:bar 42} {:sync? true})
    (is (= {:bar 42} (k/get *test-store* :foo nil {:sync? true})))))

(deftest test-get-in-assoc-in
  (testing "get-in and assoc-in"
    (k/assoc-in *test-store* [:config] {:db {:host "localhost" :port 5432}} {:sync? true})
    (is (= {:host "localhost" :port 5432}
           (k/get-in *test-store* [:config :db] nil {:sync? true})))
    (is (= "localhost"
           (k/get-in *test-store* [:config :db :host] nil {:sync? true})))))

(deftest test-update-in
  (testing "update-in"
    (k/assoc-in *test-store* [:counter] 0 {:sync? true})
    (k/update-in *test-store* [:counter] inc {:sync? true})
    (is (= 1 (k/get-in *test-store* [:counter] nil {:sync? true})))
    (k/update-in *test-store* [:counter] #(+ % 10) {:sync? true})
    (is (= 11 (k/get-in *test-store* [:counter] nil {:sync? true})))))

(deftest test-dissoc
  (testing "dissoc"
    (k/assoc *test-store* :to-delete "value" {:sync? true})
    (is (= "value" (k/get *test-store* :to-delete nil {:sync? true})))
    (k/dissoc *test-store* :to-delete {:sync? true})
    (is (nil? (k/get *test-store* :to-delete nil {:sync? true})))))

(deftest test-exists?
  (testing "exists?"
    (is (not (k/exists? *test-store* :new-key {:sync? true})))
    (k/assoc *test-store* :new-key "exists" {:sync? true})
    (is (k/exists? *test-store* :new-key {:sync? true}))))

(deftest test-keys
  (testing "keys returns all stored keys with metadata"
    (k/assoc *test-store* :a 1 {:sync? true})
    (k/assoc *test-store* :b 2 {:sync? true})
    (k/assoc *test-store* :c 3 {:sync? true})
    (let [ks (k/keys *test-store* {:sync? true})
          key-set (into #{} (map :key ks))]
      (is (= 3 (count ks)))
      (is (= #{:a :b :c} key-set))
      ;; Check metadata format
      (is (every? #(= :edn (:type %)) ks))
      (is (every? #(inst? (:last-write %)) ks)))))

(deftest test-various-value-types
  (testing "Store various value types"
    ;; String
    (k/assoc *test-store* :string "hello world" {:sync? true})
    (is (= "hello world" (k/get *test-store* :string nil {:sync? true})))

    ;; Long
    (k/assoc *test-store* :long 9223372036854775807 {:sync? true})
    (is (= 9223372036854775807 (k/get *test-store* :long nil {:sync? true})))

    ;; Double
    (k/assoc *test-store* :double 3.14159265359 {:sync? true})
    (is (= 3.14159265359 (k/get *test-store* :double nil {:sync? true})))

    ;; UUID
    (let [u (UUID/randomUUID)]
      (k/assoc *test-store* :uuid u {:sync? true})
      (is (= u (k/get *test-store* :uuid nil {:sync? true}))))

    ;; Nested map
    (k/assoc *test-store* :nested {:a {:b {:c [1 2 3]}}} {:sync? true})
    (is (= {:a {:b {:c [1 2 3]}}} (k/get *test-store* :nested nil {:sync? true})))

    ;; Set
    (k/assoc *test-store* :set #{:x :y :z} {:sync? true})
    (is (= #{:x :y :z} (k/get *test-store* :set nil {:sync? true})))))

(deftest test-persistence
  (testing "Data persists after reopening store"
    ;; Store some data
    (k/assoc *test-store* :persistent "I should persist" {:sync? true})
    (s/release-store *test-store*)

    ;; Reopen the store
    (let [store2 (s/connect-store *test-path*)]
      (try
        (is (= "I should persist" (k/get store2 :persistent nil {:sync? true})))
        (finally
          (s/release-store store2))))))

(deftest test-multi-key-operations
  (testing "multi-assoc and multi-get"
    (is (utils/multi-key-capable? *test-store*))

    ;; multi-assoc
    (k/multi-assoc *test-store* {:x 1 :y 2 :z 3} {:sync? true})
    (is (= 1 (k/get *test-store* :x nil {:sync? true})))
    (is (= 2 (k/get *test-store* :y nil {:sync? true})))
    (is (= 3 (k/get *test-store* :z nil {:sync? true})))

    ;; multi-get
    (let [result (k/multi-get *test-store* [:x :y :z :not-found] {:sync? true})]
      (is (= 1 (get result :x)))
      (is (= 2 (get result :y)))
      (is (= 3 (get result :z)))
      (is (not (contains? result :not-found))))

    ;; multi-dissoc
    (k/multi-dissoc *test-store* [:x :z] {:sync? true})
    (is (nil? (k/get *test-store* :x nil {:sync? true})))
    (is (= 2 (k/get *test-store* :y nil {:sync? true})))
    (is (nil? (k/get *test-store* :z nil {:sync? true})))))

(deftest test-get-meta
  (testing "get-meta returns metadata"
    (k/assoc *test-store* :with-meta {:data "value"} {:sync? true})
    (let [meta (k/get-meta *test-store* :with-meta nil {:sync? true})]
      (is (map? meta))
      (is (= :with-meta (:key meta)))
      (is (inst? (:last-write meta))))))

;;; Custom Type Handler Tests with Direct Store

(defrecord Point [x y])

(deftest test-custom-type-handler-with-store
  (testing "Custom type handlers work with direct store"
    (let [point-handler (reify buf/ITypeHandler
                          (type-tag [_] 0x20)
                          (type-class [_] Point)
                          (encode-type [_ buffer p encode-fn]
                            (let [^ByteBuffer b buffer]
                              (.putLong b (long (:x p)))
                              (.putLong b (long (:y p)))))
                          (decode-type [_ buffer decode-fn]
                            (let [^ByteBuffer b buffer]
                              (->Point (.getLong b) (.getLong b)))))
          registry (buf/create-handler-registry [point-handler] {})
          ;; LEGACY ENCODING. Buffer type handlers describe the buffer format,
          ;; so they only apply to it -- a store writing boring needs a boring
          ;; registry instead, which `custom-types-through-boring` covers.
          ;; Both are kept because both are real: blobs written before this
          ;; store spoke boring are still on disk and still decode.
          path (str "/tmp/konserve-lmdb-custom-type-test-" (UUID/randomUUID))
          store (s/connect-store path :type-handlers registry)]
      (try
        ;; Written as legacy BYTES: the store no longer writes that format, but
        ;; blobs already on disk still decode, and the buffer type handlers are
        ;; what makes a custom type in one readable.
        (s/put store :point
               (buf/encode-with-registry
                registry {:meta {:key :point :type :edn} :value (->Point 100 200)}))
        (let [result (k/get store :point nil {:sync? true})]
          (is (= 100 (:x result)))
          (is (= 200 (:y result)))
          (is (instance? Point result)))

        ;; Nested in collections
        (s/put store :points
               (buf/encode-with-registry
                registry {:meta {:key :points :type :edn}
                          :value [(->Point 1 2) (->Point 3 4)]}))
        (let [result (k/get store :points nil {:sync? true})]
          (is (= 2 (count result)))
          (is (instance? Point (first result))))

        (finally
          (s/release-store store)
          (delete-dir (java.io.File. path)))))))

(deftest custom-types-through-boring
  (testing "boring writes a record NATIVELY -- the type name rides on the wire
            as CBOR tag 27 -- so only the READ direction needs teaching. That
            is the whole reason this migration is worth it: a handler written
            once for boring works in every konserve backend, where a buffer
            handler worked only here. datahike-lmdb exists solely because that
            was not true before."
    (let [reg (boring/register-record (boring/tag-registry)
                                      "konserve-lmdb.store-test/Point"
                                      map->Point)
          path (str "/tmp/konserve-lmdb-boring-type-" (UUID/randomUUID))
          store (s/connect-store path :registry reg)]
      (try
        (k/assoc store :point (->Point 100 200) {:sync? true})
        (let [result (k/get store :point nil {:sync? true})]
          (is (instance? Point result))
          (is (= 100 (:x result)))
          (is (= 200 (:y result))))
        (testing "and nested in a collection"
          (k/assoc store :points [(->Point 1 2) (->Point 3 4)] {:sync? true})
          (let [result (k/get store :points nil {:sync? true})]
            (is (= 2 (count result)))
            (is (instance? Point (first result)))))
        (testing "an unregistered record is not LOST -- it comes back carrying
                  its name and fields rather than becoming a plain map"
          (let [plain (s/connect-store (str path "-b"))]
            (try
              (k/assoc plain :p (->Point 7 8) {:sync? true})
              (let [back (k/get plain :p nil {:sync? true})]
                (is (= 7 (:x back)))
                (is (= 8 (:y back))))
              (finally (s/release-store plain)
                       (delete-dir (java.io.File. (str path "-b")))))))
        (finally
          (s/release-store store)
          (delete-dir (java.io.File. path)))))))

(deftest refuses-an-encoding-it-cannot-honour
  (testing "This store writes boring now, so :BoringSerializer is HONOURED --
            that is the change. Everything else is still refused rather than
            accepted and ignored: konserve's compressor and encryptor are blob
            HEADER machinery, and this store bypasses headers entirely for the
            speed that is its whole reason to exist.

            Refusing loudly is the point. A caller who asks for something this
            store cannot do must be told, not handed a store that quietly
            wrote something else -- the failure konserve spent a release
            removing from its other backends."
    (let [dir (str "/tmp/klmdb-enc-" (System/nanoTime))]
      (testing "asking for nothing works"
        (let [st (s/connect-store dir)]
          (is (some? st))
          (s/release-store st)))
      (testing "and so does asking for boring, which is what it writes"
        (let [st (s/connect-store (str dir "-boring")
                                  :config {:encoding {:serializer :BoringSerializer}})]
          (is (some? st))
          (s/release-store st)))
      (testing "another serializer is refused"
        (is (= :store-configuration-error
               (:type (ex-data (try (s/connect-store (str dir "-fress")
                                                     :default-serializer :FressianSerializer)
                                    (catch Exception e e)))))))
      (testing "and so is a compressor, which this store has no header to record"
        (is (= :store-configuration-error
               (:type (ex-data (try (s/connect-store (str dir "-cmp")
                                                     :config {:encoding {:compressor {:type :lz4}}})
                                    (catch Exception e e))))))))))

(deftest legacy-blobs-start-with-the-map-tag
  (testing "THE INVARIANT THE FORMAT DISPATCH RESTS ON. Every value this store
            wrote before it spoke boring is a `{:meta ... :value ...}` map, so
            a legacy blob always starts with TAG_MAP (0x0C). CBOR encodes a map
            as 0xa0-0xbb, or opens with 0xd9 under stringref, and 0x0c is CBOR
            for the integer 12 -- which a konserve value never is.

            So the two formats cannot collide on byte 0, and neither needs a
            version tag: both are already self-describing there. If this ever
            stops holding, format detection silently misreads blobs rather
            than failing, which is why it is asserted rather than remembered."
    (doseq [v [{:meta {:key :a} :value 1}
               {:meta {:key :b} :value "s"}
               {:meta {:key :c} :value [1 2 3]}
               {:meta {:key :d} :value {:nested {:deep true}}}
               {:meta {:key :e} :value nil}]]
      (is (= 0x0C (bit-and (aget ^bytes (buf/encode v) 0) 0xff))
          (str "legacy blob must start with TAG_MAP: " (pr-str v)))))
  (testing "and boring never produces that byte for a konserve value, because
            a konserve value is always a map"
    (doseq [v [{:meta {:key :a} :value 1}
               {:meta {:key :c} :value [1 2 3]}]]
      (is (not= 0x0C (bit-and (aget ^bytes (boring/encode v) 0) 0xff))))))

(deftest a-store-reads-both-formats
  (testing "per BLOB, not per store -- switching the encoding needs no
            migration, exactly konserve's own model. A store holds a mix
            indefinitely and every read looks at the byte in front of it."
    (let [path (str "/tmp/klmdb-mixed-" (UUID/randomUUID))]
      (try
        ;; The legacy blob is written at the BYTE level rather than through a
        ;; write-side option, because there no longer is one -- and asserting on
        ;; bytes is the stronger test regardless: it pins the on-disk shape a
        ;; pre-boring store actually has, instead of trusting a code path to
        ;; still produce it.
        (let [legacy (s/connect-store path)]
          (s/put legacy :old (buf/encode {:meta {:key :old :type :edn}
                                          :value {:written "before"}}))
          (s/release-store legacy))
        (let [now (s/connect-store path)]
          (try
            (k/assoc now :new {:written "after"} {:sync? true})
            (testing "the legacy blob still reads through the boring store"
              (is (= {:written "before"} (k/get now :old nil {:sync? true}))))
            (testing "and the new one reads too"
              (is (= {:written "after"} (k/get now :new nil {:sync? true}))))
            (testing "and both appear in keys, which decodes meta per blob"
              (is (= #{:old :new} (set (map :key (k/keys now {:sync? true}))))))
            (finally (s/release-store now))))
        (finally (delete-dir (java.io.File. path)))))))

(deftest public-store-rejects-encryption
  (let [path (str *test-path* "/unsupported")
        spec {:backend :lmdb :id (UUID/randomUUID)
              :config {:encoding {:encryptor {:type :aes-gcm
                                              :key (secret/secret "unused")}}}}]
    (doseq [[op dir] [[store/create-store path] [store/connect-store *test-path*]]]
      (is (= :store-configuration-error
             (try (op (assoc spec :path dir) {:sync? true})
                  (catch Exception e (:type (ex-data e)))))))
    (is (not (.exists (File. path))))))

(deftest public-store-default-options
  (let [spec {:backend :lmdb :id (UUID/randomUUID) :path (str *test-path* "/defaults")
              :flags nil :map-size nil}
        opts {:sync? true}]
    (try
      (let [st (store/create-store spec opts)]
        (try
          (k/assoc st :example 42 opts)
          (finally (store/release-store spec st opts))))
      (let [st (store/connect-store spec opts)]
        (try
          (is (= 42 (k/get st :example nil opts)))
          (finally (store/release-store spec st opts))))
      (finally (store/delete-store spec opts)))))

(deftest dedicated-store-lifecycle
  (let [path (str *test-path* "/offline")
        spec {:backend :lmdb :id (UUID/randomUUID) :path path}
        opts {:sync? true}
        dir (File. path)
        lock (File. dir "lock.mdb")
        data (File. dir "data.mdb")
        unrelated (File. dir "notes")]
    (try
      (.mkdir dir)
      (spit lock "")
      (is (false? (store/store-exists? spec opts)))
      (is (thrown? Exception (store/connect-store spec opts)))
      (is (not (.exists data)))
      (is (thrown? Exception (s/delete-store path)))
      (.delete lock)
      (spit data "unrelated")
      (is (thrown? Exception (s/delete-store path)))
      (is (= "unrelated" (slurp data)))
      (.delete data)
      ;; A valid LMDB from another application is not ours to delete.
      (n/close-env (n/open-env path))
      (is (thrown? Exception (s/delete-store path)))
      (is (.exists data))
      (.delete data)
      (.delete lock)
      (doseq [flags [0 n/MDB_NOLOCK]]
        (let [st (s/connect-store path :flags flags)]
          (try
            (is (store/store-exists? spec opts))
            (is (thrown? Exception (s/delete-store path)))
            (is (.exists data))
            (finally (s/release-store st)))))
      (spit unrelated "keep")
      (is (thrown? Exception (s/delete-store path)))
      (is (= "keep" (slurp unrelated)))
      (is (.exists data))
      (.delete unrelated)
      (is (s/delete-store path))
      (is (not (.exists dir)))
      (is (nil? (s/delete-store path)))
      (finally (delete-dir dir)))))
