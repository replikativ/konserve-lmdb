(ns konserve-lmdb.conditional-write-test
  "`:expected-revision` beyond konserve's contract suite: the cases that are about
   THIS store -- its Direct API, its versioned mode, a second handle on one
   environment, a second process, keys written before revisions existed, and a
   physical copy of the environment."
  (:require [clojure.test :refer [deftest is testing]]
            [clojure.string :as str]
            [konserve.compliance-test :refer [conditional-write-compliance-test]]
            [konserve.core :as k]
            [konserve.protocols :as p]
            [konserve-lmdb.native :as n]
            [konserve-lmdb.store :as s])
  (:import [java.io File]
           [java.util UUID]))

(def ^:private map-size (* 64 1024 1024))

(defn- tmp-dir ^File []
  (doto (File. (System/getProperty "java.io.tmpdir")
               (str "klmdb-cas-" (UUID/randomUUID)))
    (.mkdirs)))

(defn- delete-dir [^File dir]
  (when (.exists dir)
    (doseq [^File f (.listFiles dir)]
      (.delete f))
    (.delete dir)))

(defmacro ^:private with-dir [[sym] & body]
  `(let [~sym (tmp-dir)]
     (try ~@body (finally (delete-dir ~sym)))))

(defn- connect [^File dir & opts]
  (apply s/connect-store (.getPath dir) :map-size map-size opts))

(defn- outcome
  "`:ok`, or the `:type` of the ex-info the write raised."
  [f]
  (try (f) :ok
       (catch clojure.lang.ExceptionInfo e (or (:type (ex-data e)) e))))

(defn- fenced-increments
  "Each of `stores` increments `:c` `per` times, on its own thread. Every increment
   READS value and revision, then writes in a SEPARATE call fenced on that
   revision, retrying on conflict. Unfenced, this loses increments."
  [stores per]
  (k/assoc (first stores) :c 0 {:sync? true})
  (let [conflicts (atom 0)
        fs (doall
            (for [st stores]
              (future
                (dotimes [_ per]
                  (loop []
                    (let [[v r] (k/get st :c nil {:sync? true :with-revision? true})]
                      (when (= :konserve/revision-mismatch
                               (outcome #(k/assoc st :c (inc v) {:sync? true :expected-revision r})))
                        (swap! conflicts inc)
                        (recur))))))))]
    (run! deref fs)
    {:final (k/get (first stores) :c nil {:sync? true})
     :conflicts @conflicts}))

(deftest versioned-store-contract-test
  (testing "konserve's contract holds in versioned mode too, where a write appends a
            version and a delete appends a tombstone rather than removing anything"
    (with-dir [dir]
      (let [store (connect dir :versioned? true)]
        (try
          (is (= :machine (k/conditional-write-domain store)))
          (conditional-write-compliance-test store)
          (finally (s/release-store store)))))))

(deftest deleted-then-recreated-test
  (doseq [versioned? [false true]]
    (testing (str "versioned? " versioned?)
      (with-dir [dir]
        (let [store (connect dir :versioned? versioned?)]
          (try
            (k/assoc store :k :one {:sync? true})
            (let [r0 (k/revision store :k {:sync? true})]
              (k/dissoc store :k {:sync? true})
              (testing "a deleted key reads as absent, revision and all"
                (is (= k/absent (k/revision store :k {:sync? true})))
                (is (= [nil k/absent] (k/get store :k nil {:sync? true :with-revision? true}))))
              (testing "a fenced write on the revision from before the delete is refused"
                (is (= :konserve/revision-mismatch
                       (outcome #(k/assoc store :k :stale {:sync? true :expected-revision r0}))))
                (is (false? (k/exists? store :k {:sync? true}))))
              (testing "create-if-absent recreates it, under a revision it never had"
                (is (= :ok (outcome #(k/assoc store :k :two {:sync? true :expected-revision k/absent}))))
                (let [r1 (k/revision store :k {:sync? true})]
                  (is (not= r0 r1))
                  (testing "and the pre-delete revision still does not match the new value"
                    (is (= :konserve/revision-mismatch
                           (outcome #(k/assoc store :k :stale {:sync? true :expected-revision r0}))))
                    (is (= :two (k/get store :k nil {:sync? true})))))))
            (finally (s/release-store store))))))))

(deftest unconditional-writers-move-the-revision-test
  (testing "every konserve write mints a revision, so a fenced writer is refused
            after ANY other write, fenced or not"
    (with-dir [dir]
      (let [store (connect dir)]
        (try
          (doseq [[label write!]
                  [[:assoc #(k/assoc store :k :other {:sync? true})]
                   [:update-in #(k/update-in store [:k] (constantly :other) {:sync? true})]
                   [:bassoc #(k/bassoc store :k (.getBytes "other") {:sync? true})]
                   [:multi-assoc #(k/multi-assoc store {:k :other :j 1} {:sync? true})]
                   [:immutable-multi-assoc
                    #(k/multi-assoc store {:k :other} {:sync? true :meta-all {:immutable? true}})]]]
            (testing (name label)
              (k/assoc store :k :mine {:sync? true})
              (let [r (k/revision store :k {:sync? true})]
                (write!)
                (is (not= r (k/revision store :k {:sync? true})))
                (is (= :konserve/revision-mismatch
                       (outcome #(k/assoc store :k :lost {:sync? true :expected-revision r})))))))
          (testing "deletes: multi-dissoc and batch-dissoc"
            (doseq [delete! [#(k/multi-dissoc store [:k] {:sync? true})
                             #(k/batch-dissoc store [:k] {:sync? true})]]
              (k/assoc store :k :mine {:sync? true})
              (let [r (k/revision store :k {:sync? true})]
                (delete!)
                (is (= :konserve/revision-mismatch
                       (outcome #(k/assoc store :k :lost {:sync? true :expected-revision r}))))
                (is (false? (k/exists? store :k {:sync? true}))))))
          (finally (s/release-store store)))))))

(deftest direct-api-test
  (testing "Direct API writes carry no konserve metadata, so no revision: they do not
            participate in fencing, but they are never mistaken for absence"
    (with-dir [dir]
      (let [store (connect dir)
            ;; Arbitrary bytes that happen to decode (as the text "ello wor"),
            ;; which is the case that reaches the revision comparison at all.
            raw (fn [] (.getBytes "hello world"))
            raw? (fn [k] (= "hello world" (some-> ^bytes (s/get store k) (String.))))]
        (try
          (testing "create-if-absent does not overwrite a Direct-API value"
            (s/put store :d (raw))
            (is (= :konserve/revision-mismatch
                   (outcome #(k/assoc store :d 1 {:sync? true :expected-revision k/absent}))))
            (is (raw? :d)))
          (testing "even one whose bytes decode to nil"
            (s/put store :d-nil (byte-array [(unchecked-byte 0xf6)]))
            (is (= :konserve/revision-mismatch
                   (outcome #(k/assoc store :d-nil 1 {:sync? true :expected-revision k/absent}))))
            (is (= [(unchecked-byte 0xf6)] (vec (s/get store :d-nil)))))
          (testing "or one that does not decode at all -- refused by the decoder, as an
                    unconditional konserve write over it is"
            (s/put store :d-bad (.getBytes "raw"))
            (is (not= :ok (outcome #(k/assoc store :d-bad 1 {:sync? true :expected-revision k/absent}))))
            (is (= "raw" (String. ^bytes (s/get store :d-bad)))))
          (testing "a Direct-API value has no revision to read or to fence on"
            (is (= :konserve/revision-unavailable
                   (outcome #(k/revision store :d {:sync? true}))))
            (is (= :konserve/revision-unavailable
                   (outcome #(k/assoc store :d 1 {:sync? true :expected-revision "any"}))))
            (is (raw? :d)))
          (testing "a Direct-API put over a fenced key strands the old revision"
            (k/assoc store :k :mine {:sync? true})
            (let [r (k/revision store :k {:sync? true})]
              (s/put store :k (raw))
              (is (= :konserve/revision-unavailable
                     (outcome #(k/assoc store :k :lost {:sync? true :expected-revision r}))))
              (is (raw? :k))))
          (testing "a Direct-API delete makes the key absent to a fenced writer"
            (k/assoc store :k :mine {:sync? true})
            (let [r (k/revision store :k {:sync? true})]
              (s/del store :k)
              (is (= :konserve/revision-mismatch
                     (outcome #(k/assoc store :k :lost {:sync? true :expected-revision r}))))
              (is (= :ok (outcome #(k/assoc store :k :new {:sync? true :expected-revision k/absent}))))))
          (testing "multi-put likewise"
            (k/assoc store :m :mine {:sync? true})
            (let [r (k/revision store :m {:sync? true})]
              (s/multi-put store [[:m (raw)]])
              (is (= :konserve/revision-unavailable
                     (outcome #(k/assoc store :m :lost {:sync? true :expected-revision r}))))
              (is (raw? :m))))
          (finally (s/release-store store)))))))

(deftest pre-revision-keys-test
  (testing "a key written before revisions existed: metadata with no `:revision`,
            which is what every konserve-lmdb before conditional writes stored"
    (with-dir [dir]
      (let [store (connect dir)
            old-meta (fn [_] {:key :old :type :edn :last-write (java.util.Date.)})]
        (try
          (p/-assoc-in store [:old] old-meta {:v 1} {:sync? true})
          (is (not (contains? (k/get-meta store :old nil {:sync? true}) :revision)))
          (testing "it reads normally"
            (is (= {:v 1} (k/get store :old nil {:sync? true}))))
          (testing "its revision cannot be read -- there is none to fence on"
            (is (= :konserve/revision-unavailable
                   (outcome #(k/revision store :old {:sync? true}))))
            (is (= [{:v 1} nil] (k/get store :old nil {:sync? true :with-revision? true}))
                "the value comes back beside no revision, as on konserve's default backing"))
          (testing "and a conditional write is refused, never accepted unconditionally"
            (is (= :konserve/invalid-expected-revision
                   (outcome #(k/assoc store :old {:v :lost} {:sync? true :expected-revision nil}))))
            (is (= :konserve/revision-unavailable
                   (outcome #(k/assoc store :old {:v :lost} {:sync? true :expected-revision "guess"}))))
            (is (= :konserve/revision-unavailable
                   (outcome #(k/update-in store [:old] (constantly :lost)
                                          {:sync? true :expected-revision "guess"}))))
            (is (= :konserve/revision-mismatch
                   (outcome #(k/assoc store :old {:v :lost} {:sync? true :expected-revision k/absent})))
                "it exists, so create-if-absent is refused")
            (is (= {:v 1} (k/get store :old nil {:sync? true}))))
          (testing "one unconditional write mints a revision, and it is fenceable from then on"
            (k/update-in store [:old :v] inc {:sync? true})
            (let [r (k/revision store :old {:sync? true})]
              (is (string? r))
              (is (= :ok (outcome #(k/assoc store :old {:v 3} {:sync? true :expected-revision r}))))
              (is (= :konserve/revision-mismatch
                     (outcome #(k/assoc store :old {:v :lost} {:sync? true :expected-revision r}))))))
          (finally (s/release-store store)))))))

(deftest with-revision-pairs-value-and-revision-test
  (testing "`:with-revision?` returns a value and the revision OF THAT VALUE, even
            while another thread writes -- it once re-read the key for the revision,
            pairing a value with a later write's token"
    (with-dir [dir]
      (let [store (connect dir)
            n 5000
            revs (atom {})]
        (try
          (k/assoc store :p -1 {:sync? true})
          (let [w (future (dotimes [i n]
                            (let [[_ r] (k/assoc store :p i {:sync? true :with-revision? true})]
                              (swap! revs assoc r i))))
                seen (loop [acc []]
                       (if (realized? w)
                         acc
                         (recur (conj acc (k/get store :p nil {:sync? true :with-revision? true})))))]
            @w
            (let [m @revs
                  checked (filter (fn [[_ r]] (contains? m r)) seen)
                  bad (remove (fn [[v r]] (= v (m r))) checked)]
              (is (seq checked) "the reader must have overlapped the writer")
              (is (empty? bad) (str (count bad) " of " (count checked)
                                    " reads paired a value with another write's revision"))))
          (finally (s/release-store store)))))))

(deftest two-handles-one-environment-test
  (testing "two store handles on ONE environment, racing read-then-fenced-write
            increments: nothing is lost. Without the fence this loses roughly half.

            konserve takes no lock for this store (it is `PLockFreeStore`), so the
            only thing ordering these writers is the comparison inside LMDB's write
            transaction. Both handles are opened before either writes; LMDB asks
            that one process not open an environment twice, because the second
            open resets the lock table -- harmless before any transaction starts,
            which is how this test uses it."
    (with-dir [dir]
      (let [h1 (connect dir)
            h2 (connect dir)]
        (try
          (let [{:keys [final conflicts]} (fenced-increments [h1 h2 h1 h2] 250)]
            (is (= 1000 final) "every increment survives")
            (is (pos? conflicts) "and the writers actually contended"))
          (finally
            (s/release-store h2)
            (s/release-store h1)))))))

(deftest nolock-claims-no-domain-test
  (testing "MDB_NOLOCK removes the writer lock the fence rests on, so the store
            claims no domain and konserve refuses `:expected-revision`"
    (with-dir [dir]
      (let [store (connect dir :flags n/MDB_NOLOCK)]
        (try
          (is (nil? (k/conditional-write-domain store)))
          (is (= :konserve/conditional-write-unsupported
                 (outcome #(k/assoc store :k 1 {:sync? true :expected-revision k/absent}))))
          (is (false? (k/exists? store :k {:sync? true})))
          (finally (s/release-store store)))))))

(deftest copied-environment-test
  (testing "a physical copy of the environment -- a fork, a backup -- carries every
            revision verbatim, and from then on the two are independent stores:
            each fences its own writers and neither sees the other's"
    (with-dir [src-dir]
      (with-dir [dst-dir]
        (let [src (connect src-dir)]
          (try
            (k/assoc src :k :before-copy {:sync? true})
            (let [r0 (k/revision src :k {:sync? true})]
              ;; compact! is a byte-level copy of the B-tree, as a ZFS clone is
              ;; of the whole file.
              (s/compact! src (.getPath dst-dir))
              (let [dst (connect dst-dir)]
                (try
                  (is (= r0 (k/revision dst :k {:sync? true}))
                      "the copy holds the same value under the same revision")
                  (is (= :ok (outcome #(k/assoc src :k :src {:sync? true :expected-revision r0}))))
                  (is (= r0 (k/revision dst :k {:sync? true}))
                      "a write to one does not move the other")
                  (is (= :ok (outcome #(k/assoc dst :k :dst {:sync? true :expected-revision r0})))
                      "so a token read before the copy is good once on each side")
                  (is (not= (k/revision src :k {:sync? true}) (k/revision dst :k {:sync? true}))
                      "and the revisions minted after the copy are distinct")
                  (is (= :konserve/revision-mismatch
                         (outcome #(k/assoc dst :k :lost
                                            {:sync? true
                                             :expected-revision (k/revision src :k {:sync? true})}))))
                  (finally (s/release-store dst)))))
            (finally (s/release-store src))))))))

(defn- run-worker
  "One worker in its own JVM on this JVM's classpath. Returns a future of its
   parsed result, so several can race."
  [& args]
  (future
    (let [p (-> (ProcessBuilder. ^java.util.List
                 (into ["java" "--enable-native-access=ALL-UNNAMED"
                        "-cp" (System/getProperty "java.class.path")
                        "clojure.main" "-m" "konserve-lmdb.xproc-worker"]
                       args))
                (.redirectErrorStream true)
                (.start))
          out (slurp (.getInputStream p))]
      (.waitFor p)
      (read-string (last (remove str/blank? (str/split-lines out)))))))

(deftest ^:slow two-processes-race-test
  (testing "two PROCESSES racing read-then-fenced-write increments on one
            environment: nothing is lost. This is the `:machine` claim itself."
    (with-dir [dir]
      (let [store (s/connect-store (.getPath dir))]
        (try
          (k/assoc store :c 0 {:sync? true})
          (let [per 300
                results (mapv deref [(run-worker "incr" (.getPath dir) (str per) "2")
                                     (run-worker "incr" (.getPath dir) (str per) "2")])]
            (is (every? #(= per (:done %)) results) (pr-str results))
            (is (= (* 2 per) (k/get store :c nil {:sync? true}))
                "every increment from both processes survives")
            ;; The workers start together (see the worker's `:ready` barrier),
            ;; so they do contend; a run without conflicts would show nothing
            ;; was lost but not that the fence was needed.
            (is (pos? (reduce + (map :conflicts results)))
                (str "the processes must actually have contended: " (pr-str results))))
          (finally (s/release-store store)))))))
