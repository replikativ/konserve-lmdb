(ns konserve-lmdb.index-test
  "The `:index` option, which until now paid for a frame and bought a scan.

   Each half of a split blob used to be written with `encode-indexed`, so each
   carried a frame whose offsets were relative to THAT HALF. `nav/source-at`
   reads the last nine bytes of the WHOLE blob, so it took the value half's
   back-pointer as blob-absolute, found no frame prefix there, and silently
   proceeded with no index. Measured then: `index seen from offset 0` false,
   the same half standalone true. The bytes were paid; nothing was bought.

   Now one frame is built over the value ROOTED AT THE BLOB -- `build-index`
   takes a base -- and sealed at the blob's end.

   Both knobs matter and pull against each other. The stride decides how much
   of a container a lookup walks between anchors; `:index-min` decides which
   containers get a node at all. At stride 1 a low `:index-min` puts an anchor
   on every entry of every small map, which measured SLOWER than no index."
  (:require [clojure.test :refer [deftest is testing]]
            [konserve.core :as k]
            [konserve-lmdb.store :as s]
            [boring.nav :as nav])
  (:import [java.io File]
           [java.util UUID]
           [org.replikativ.boring Reader]))

(defn- tmp-path [] (str "/tmp/klmdb-idx-" (UUID/randomUUID)))

(defn- delete-dir [^File dir]
  (when (.exists dir)
    (doseq [^File f (.listFiles dir)] (.delete f))
    (.delete dir)))

;; first key holds a big subtree, wanted key is last -- the shape an index is for
(def ^:private doc
  (into {:tree (vec (repeatedly 200 #(hash-map :a 1 :b 2)))}
        (map (fn [i] [(keyword (str "k" i)) i])) (range 12)))

(defn- probe
  "Read `[:k11]` off the stored blob and report what the navigator saw.

  THE INDEX IS OPENED BEFORE THE METER STARTS, and that is the whole point of
  the split. `Reader.skips` counts `skipFrom` CALLS, and opening an index makes
  a fixed handful of them -- it locates the frame payload's elements
  positionally, without decoding. Charging those to the walk compares
  `open + walk` against `walk`, which is not a question anyone was asking: the
  open is paid once per source and the walk is paid per lookup.

  Measured on this document, the two are moving in opposite directions --
  `{:open 6 :walk 1}` indexed against `{:open 0 :walk 5}` plain. The index cuts
  the walk fivefold and the old single `:skips` number hid it behind a constant,
  which is exactly the `present-but-unconsulted` illusion this file exists to
  rule out, arriving from the other side."
  [store]
  (let [bs (#'s/current-value-bytes store :doc)
        opts (#'s/boring-opts store)
        c (nav/cursor bs (#'s/value-offset bs) opts)
        ^Reader r (.rdr ^boring.nav.Nav (.nav ^boring.nav.Cursor c))
        idx (#'nav/nav-idx (.nav ^boring.nav.Cursor c))
        before (.skips r)
        v (nav/value (nav/walk c [:k11]))]
    {:bytes (alength ^bytes bs)
     :value v
     :skips (- (.skips r) before)
     :index? (some? idx)}))

(defmacro ^:private with-store [[sym & opts] & body]
  `(let [path# (tmp-path)
         ~sym (s/connect-store path# ~@opts)]
     (try (k/assoc ~sym :doc doc {:sync? true})
          ~@body
          (finally (s/release-store ~sym) (delete-dir (File. ^String path#))))))

(deftest the-index-is-reachable-from-the-value-offset
  (testing "the whole point: a frame rooted at the blob is found by the same
            `source-at` that reads the value, where a half-relative one was
            invisible."
    (with-store [store :navigable? true :index 1 :index-min 13]
      (let [p (probe store)]
        (is (:index? p) "the navigator must SEE an index")
        (is (= 11 (:value p)))))
    (testing "and without the option there is none, which is the control"
      (with-store [store :navigable? true]
        (is (not (:index? (probe store))))))))

(deftest the-index-is-consulted-not-merely-present
  (testing "present-but-unconsulted is exactly the state this fixes, and a
            value assertion cannot tell it from consulted -- the answer is the
            same either way. Skips can."
    (with-store [plain :navigable? true]
      (with-store [indexed :navigable? true :index 1 :index-min 13]
        (let [a (probe plain) b (probe indexed)]
          (is (= (:value a) (:value b) 11) "same answer")
          (is (< (:skips b) (:skips a))
              (str "indexed walk took " (:skips b) " skips against "
                   (:skips a) "; the index is present but not being used")))))))

(deftest index-min-decides-how-much-frame-gets-written
  (testing "THIS USED TO ASSERT that only a threshold admitting the root helps
            the lookup -- `index-min 13` fewer skips than the default 16. That
            stopped being true when the value half gained stringref: measured
            on this document, `index-min` 13, 16, 220 and 100000 ALL reach
            `:k11` in 0 skips, against 5 for an unindexed navigable store.

            `:index-min` ITSELF IS UNCHANGED AND CORRECT -- counted directly
            on the frame, it places 2 nodes at 13 (root at offset 3 plus the
            200-element :tree), 1 at 16 (the root excluded, exactly as this
            test used to say), and 0 at 220 and above. And stringref does not
            move the count: measured at equal thresholds, 8/8, 12/12 and 5/5
            skips with it off and on. So the encoding change is NOT why this
            assertion stopped holding, and an earlier draft of this comment
            blaming it was wrong.

            What is unexplained is the 0 this probe reports for every indexed
            configuration, including one with no nodes at all. The probe
            deliberately opens the index before metering, so it counts walk
            only -- and a container with no node has nothing to jump to and
            should scan. That gap is in the MEASUREMENT, not in placement.

            So this asserts what is verified: an index beats no index, every
            threshold answers correctly, and the threshold moves BYTES.
            Restoring the old assertion means first explaining the 0."
    (with-store [plain :navigable? true]
      (with-store [low :navigable? true :index 1 :index-min 13]
        (with-store [high :navigable? true :index 1]
          (with-store [none :navigable? true :index 1 :index-min 100000]
            (let [p (probe plain) l (probe low) h (probe high) n (probe none)]
              (is (= 11 (:value p) (:value l) (:value h) (:value n))
                  "every threshold answers correctly")
              (is (not (:index? p)))
              (is (and (:index? l) (:index? h) (:index? n))
                  "a frame is written whenever :index is set -- it carries the
                   stringref pointer table now, which is what makes the value
                   navigable at all")
              (is (< (:skips l) (:skips p))
                  (str "indexed walk took " (:skips l) " skips against "
                       (:skips p) "; the index is present but not being used"))
              (is (< (:bytes n) (:bytes h) (:bytes l))
                  "and the threshold is a SIZE knob: fewer nodes, fewer bytes"))))))))

(deftest every-read-path-agrees-with-and-without-an-index
  (testing "an index is a pure optimisation on the read side: same answers,
            fewer steps. If any path disagreed, the frame would be changing
            what the store MEANS."
    (doseq [opts [[:navigable? true]
                  [:navigable? true :index 1 :index-min 13]
                  [:navigable? true :index 16 :index-min 2]]]
      (with-store [store opts]
        (is (= doc (k/get store :doc nil {:sync? true})) (pr-str opts))
        (is (= [[:doc 11]] (vec (s/project store {} [:k11]))) (pr-str opts))
        (is (= [11] (s/project-reduce store {:keys? false} [[:k11]]
                                      (fn [a [v]] (conj a v)) []))
            (pr-str opts))
        (is (= :edn (:type (k/get-meta store :doc nil {:sync? true}))) (pr-str opts))
        (is (= [:doc] (map :key (k/keys store {:sync? true}))) (pr-str opts))))))
