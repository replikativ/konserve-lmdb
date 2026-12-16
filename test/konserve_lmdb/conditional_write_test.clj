(ns konserve-lmdb.conditional-write-test
  "`:expected-revision` beyond konserve's contract suite: the cases that are about
   THIS store -- its Direct API, its versioned mode, threads sharing one handle,
   other processes (including at first open), keys written before revisions
   existed, MDB_NOLOCK, and a physical copy of the environment."
  (:require [clojure.core.async :refer [<!!]]
            [clojure.test :refer [deftest is testing]]
            [clojure.string :as str]
            [konserve.compliance-test :refer [conditional-write-compliance-test]]
            [konserve.core :as k]
            [konserve.protocols :as p]
            [konserve-lmdb.native :as n]
            [konserve-lmdb.store :as s])
  (:import [java.io File]
           [java.util UUID]
           [java.util.concurrent CyclicBarrier TimeUnit]))

(def ^:private map-size (* 64 1024 1024))

(defn- tmp-dir ^File []
  (doto (File. (System/getProperty "java.io.tmpdir")
               (str "klmdb-cas-" (UUID/randomUUID)))
    (.mkdirs)))

(defn- delete-dir [^File dir]
  (when (.exists dir)
    (doseq [^File f (.listFiles dir)]
      (if (.isDirectory f) (delete-dir f) (.delete f)))
    (.delete dir)))

(defmacro ^:private with-dir [[sym] & body]
  `(let [~sym (tmp-dir)]
     (try ~@body (finally (delete-dir ~sym)))))

(defn- connect [^File dir & opts]
  (apply s/connect-store (.getPath dir) :map-size map-size opts))

(defn- outcome
  "`:ok`, or the `:type` of the ex-info the call raised -- thrown, or, in the
   async arm, delivered as a value on the channel."
  [f]
  (let [r (try (let [v (f)]
                 (if (instance? clojure.core.async.impl.channels.ManyToManyChannel v) (<!! v) v))
               (catch clojure.lang.ExceptionInfo e e))]
    (if (instance? clojure.lang.ExceptionInfo r)
      (or (:type (ex-data r)) r)
      :ok)))

(def ^:private modes [false true])

(defn- fenced-increments
  "`threads` threads share ONE handle and increment `:c` `per` times each,
   starting together. Every increment READS value and revision, then writes in a
   SEPARATE call fenced on that revision, retrying on conflict. konserve takes no
   lock for this store (it is `PLockFreeStore`), so the only thing ordering these
   writers is the comparison inside LMDB's write transaction. Unfenced, this
   loses increments."
  [store threads per]
  (k/assoc store :c 0 {:sync? true})
  (let [conflicts (atom 0)
        barrier (CyclicBarrier. threads)
        fs (doall
            (for [_ (range threads)]
              (future
                (.await barrier 30 TimeUnit/SECONDS)
                (dotimes [_ per]
                  (loop []
                    (let [[v r] (k/get store :c nil {:sync? true :with-revision? true})]
                      (when (= :konserve/revision-mismatch
                               (outcome #(k/assoc store :c (inc v) {:sync? true :expected-revision r})))
                        (swap! conflicts inc)
                        (recur))))))))]
    (run! #(deref % 120000 ::timeout) fs)
    {:final (k/get store :c nil {:sync? true})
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

(deftest invalid-tokens-fail-closed-test
  (testing "any :expected-revision that is not the stored token or `absent` is
            refused -- `false` included, which is falsy but still a token someone
            passed. It must never become an unconditional write."
    (doseq [versioned? modes
            sync? [true false]
            token [false :not-a-revision 0 ""]]
      (testing (str "versioned? " versioned? ", sync? " sync? ", token " (pr-str token))
        (with-dir [dir]
          (let [store (connect dir :versioned? versioned?)
                opts {:sync? sync? :expected-revision token}
                ran (atom 0)]
            (try
              (k/assoc store :head :original {:sync? true})
              (is (= :konserve/revision-mismatch
                     (outcome #(k/assoc store :head :replacement opts))))
              (is (= :konserve/revision-mismatch
                     (outcome #(k/update-in store [:head] (fn [_] (swap! ran inc) :replacement) opts))))
              (is (zero? @ran) "a refused update does not run the caller's function")
              (is (= :original (k/get store :head nil {:sync? true})))
              (testing "and on a missing key it creates nothing"
                (is (= :konserve/revision-mismatch
                       (outcome #(k/assoc store :missing :x opts))))
                (is (false? (k/exists? store :missing {:sync? true}))))
              (finally (s/release-store store)))))))))

(deftest deleted-then-recreated-test
  (doseq [versioned? modes]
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
            after ANY other write, fenced or not -- binary and multi-key included"
    (doseq [versioned? modes]
      (testing (str "versioned? " versioned?)
        (with-dir [dir]
          (let [store (connect dir :versioned? versioned?)]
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
              (finally (s/release-store store)))))))))

(deftest direct-api-presence-test
  (testing "a Direct-API value carries no konserve metadata, so no revision -- but it
            is THERE, and create-only must not overwrite it, whatever its bytes"
    (doseq [versioned? modes
            [label ^bytes bs] [[:decodable (.getBytes "hello world")]
                               [:cbor-nil (byte-array [(unchecked-byte 0xf6)])]
                               [:undecodable (.getBytes "raw")]]]
      (testing (str "versioned? " versioned? ", " (name label))
        (with-dir [dir]
          (let [store (connect dir :versioned? versioned?)
                same? #(= (vec bs) (vec (s/get store :d)))]
            (try
              (s/put store :d bs)
              (is (= :konserve/revision-mismatch
                     (outcome #(k/assoc store :d 1 {:sync? true :expected-revision k/absent}))))
              (is (= :konserve/revision-mismatch
                     (outcome #(k/update-in store [:d] (constantly 1) {:sync? true :expected-revision k/absent}))))
              (is (= :konserve/revision-unavailable
                     (outcome #(k/assoc store :d 1 {:sync? true :expected-revision "any"}))))
              (is (= :konserve/revision-unavailable (outcome #(k/revision store :d {:sync? true})))
                  "present, with no revision -- neither `absent` nor a codec error")
              (is (same?))
              (finally (s/release-store store)))))))))

(deftest direct-api-zero-length-test
  (testing "an unversioned zero-length Direct-API value is present, though
            `read-mdb-val` reads it as nil"
    (with-dir [dir]
      (let [store (connect dir)]
        (try
          (s/put store :z (byte-array 0))
          (is (= :konserve/revision-mismatch
                 (outcome #(k/assoc store :z 1 {:sync? true :expected-revision k/absent}))))
          (is (= :konserve/revision-unavailable (outcome #(k/revision store :z {:sync? true}))))
          (is (not= [nil k/absent] (try (k/get store :z nil {:sync? true :with-revision? true})
                                        (catch Exception _ :refused)))
              "a revision-bearing read must not report it absent")
          (testing "once it is deleted, create-only succeeds"
            (s/del store :z)
            (is (= :ok (outcome #(k/assoc store :z 1 {:sync? true :expected-revision k/absent})))))
          (finally (s/release-store store))))))
  (testing "versioned, a zero-length entry is a tombstone, so it reads as absent"
    (with-dir [dir]
      (let [store (connect dir :versioned? true)]
        (try
          (s/put store :z (byte-array 0))
          (is (= k/absent (k/revision store :z {:sync? true})))
          (finally (s/release-store store)))))))

(deftest direct-api-unversioned-interleaving-test
  (testing "UNVERSIONED: Direct-API writes do not participate in fencing, but a
            fenced writer is never accepted over them. (Versioned stores do not
            support mixing the two APIs on one key -- a Direct-API put lands
            BELOW every version and is not seen as the key's value at all.)"
    (with-dir [dir]
      (let [store (connect dir)
            raw (fn [] (.getBytes "hello world"))
            raw? (fn [k] (= "hello world" (some-> ^bytes (s/get store k) (String.))))]
        (try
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
          (testing "recovery from undecodable bytes: an ordinary write over them fails
                    decoding the old value, so delete first"
            (s/put store :u (.getBytes "raw"))
            (is (not= :ok (outcome #(k/assoc store :u 1 {:sync? true}))))
            (k/dissoc store :u {:sync? true})
            (is (= :ok (outcome #(k/assoc store :u 1 {:sync? true :expected-revision k/absent})))))
          (finally (s/release-store store)))))))

(deftest pre-revision-keys-test
  (testing "a key written before revisions existed: metadata with no `:revision`,
            which is what every konserve-lmdb before conditional writes stored"
    (doseq [versioned? modes]
      (testing (str "versioned? " versioned?)
        (with-dir [dir]
          (let [store (connect dir :versioned? versioned?)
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
              (finally (s/release-store store)))))))))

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

(deftest shared-handle-contention-test
  (testing "threads sharing ONE handle race read-then-fenced-write increments:
            nothing is lost. One handle per environment per process is the only
            supported configuration -- LMDB forbids opening an environment twice
            in one process."
    (doseq [versioned? modes]
      (testing (str "versioned? " versioned?)
        (with-dir [dir]
          (let [store (connect dir :versioned? versioned?)]
            (try
              (let [{:keys [final conflicts]} (fenced-increments store 4 250)]
                (is (= 1000 final) "every increment survives")
                (is (pos? conflicts) "and the writers actually contended"))
              (finally (s/release-store store)))))))))

(deftest nolock-claims-no-domain-test
  (testing "MDB_NOLOCK removes the writer lock the fence rests on, so the store
            claims no domain, and refuses every revision-bearing call -- reads
            included -- rather than handing out tokens nothing here can honour"
    (with-dir [dir]
      (let [store (connect dir :flags n/MDB_NOLOCK)
            refused? #{:konserve/conditional-write-unsupported
                       :konserve/with-revision-unsupported}]
        (try
          (is (nil? (k/conditional-write-domain store)))
          (k/assoc store :k {:a 1} {:sync? true})
          (doseq [sync? [true false]
                  :let [o {:sync? sync?}]]
            (testing (str "sync? " sync?)
              (is (refused? (outcome #(k/get store :k nil (assoc o :with-revision? true)))))
              (is (refused? (outcome #(k/get-in store [:k :a] nil (assoc o :with-revision? true)))))
              (is (refused? (outcome #(k/revision store :k o))))
              (is (refused? (outcome #(k/assoc store :n 1 (assoc o :expected-revision k/absent)))))
              (is (refused? (outcome #(k/assoc store :k 2 (assoc o :with-revision? true)))))
              (is (refused? (outcome #(k/update-in store [:k :a] inc (assoc o :expected-revision k/absent)))))
              (is (refused? (outcome #(k/update-in store [:k :a] inc (assoc o :with-revision? true)))))
              (testing "nothing was written by the refused calls"
                (is (= {:a 1} (k/get store :k nil {:sync? true})))
                (is (false? (k/exists? store :n {:sync? true}))))
              (testing "the backend refuses too, not only konserve core"
                (is (refused? (outcome #(p/-get-in store [:k] nil (assoc o :with-revision? true)))))
                (is (refused? (outcome #(p/-revision store :k o))))
                (is (refused? (outcome #(p/-assoc-in store [:n] identity 1 (assoc o :expected-revision k/absent))))))))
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

(def ^:private worker-timeout-s 180)

(defn run-worker
  "One worker in its own JVM on this JVM's classpath. Returns a future of its
   parsed result, so several can race. A worker that has not finished after
   `worker-timeout-s` is killed and reported as `{:error :timeout}` -- the
   suite must not hang on a dead or stuck worker."
  [& args]
  (future
    (let [p (-> (ProcessBuilder. ^java.util.List
                 (into ["java" "--enable-native-access=ALL-UNNAMED"
                        "-cp" (System/getProperty "java.class.path")
                        "clojure.main" "-m" "konserve-lmdb.xproc-worker"]
                       args))
                (.redirectErrorStream true)
                (.start))
          out (future (slurp (.getInputStream p)))]
      (if (.waitFor p worker-timeout-s TimeUnit/SECONDS)
        (let [lines (remove str/blank? (str/split-lines (deref out 10000 "")))]
          (try (read-string (last lines))
               (catch Exception _ {:error :unreadable :output (vec lines)})))
        (do (.destroyForcibly p)
            {:error :timeout})))))

(deftest ^:slow two-processes-race-test
  (testing "two PROCESSES racing read-then-fenced-write increments on one
            environment: nothing is lost. This is the `:machine` claim itself."
    (with-dir [dir]
      (with-dir [bdir]
        (let [store (s/connect-store (.getPath dir))]
          (try
            (k/assoc store :c 0 {:sync? true})
            (let [per 300
                  results (mapv deref [(run-worker "incr" (.getPath dir) (str per) "2" (.getPath bdir))
                                       (run-worker "incr" (.getPath dir) (str per) "2" (.getPath bdir))])]
              (is (every? #(= per (:done %)) results) (pr-str results))
              (is (= (* 2 per) (k/get store :c nil {:sync? true}))
                  "every increment from both processes survives")
              ;; The workers start together (a file barrier), so they do contend;
              ;; a run without conflicts would show nothing was lost but not that
              ;; the fence was needed.
              (is (pos? (reduce + (keep :conflicts results)))
                  (str "the processes must actually have contended: " (pr-str results))))
            (finally (s/release-store store))))))))

(deftest ^:slow two-processes-first-open-test
  (testing "two PROCESSES are the first to open a fresh directory, at once, and
            both create-only `:head`: exactly one succeeds, and both agree on the
            key format. The parent opens nothing beforehand -- initialisation is
            exactly what is under test."
    (with-dir [base]
      (with-dir [bdir]
        (let [rounds 40
              results (mapv deref [(run-worker "first-open" (.getPath base) (str rounds) "2" (.getPath bdir) "a")
                                   (run-worker "first-open" (.getPath base) (str rounds) "2" (.getPath bdir) "b")])]
          (is (every? vector? results) (pr-str results))
          (when (every? vector? results)
            (doseq [r (range rounds)
                    :let [[a b] (map #(nth % r) results)]]
              (is (= :v2 (:key-format a) (:key-format b))
                  (str "round " r ": both processes must use one key format " (pr-str [a b])))
              (is (= #{:accepted :konserve/revision-mismatch} (set (map :outcome [a b])))
                  (str "round " r ": exactly one create-only may succeed " (pr-str [a b]))))
            (testing "and each directory holds exactly the winner's head"
              (doseq [r (range rounds)
                      :let [[a _] (map #(nth % r) results)
                            store (s/connect-store (str (.getPath base) "/" r))]]
                (try
                  (is (= (if (= :accepted (:outcome a)) "a" "b")
                         (k/get store :head nil {:sync? true})))
                  (is (= 1 (count (k/keys store {:sync? true}))))
                  (finally (s/release-store store)))))))))))
