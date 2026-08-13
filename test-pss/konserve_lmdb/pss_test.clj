(ns konserve-lmdb.pss-test
  "Proof that konserve-lmdb backs a yggdrasil durable CRDT: a G-Set whose PSS
  value serialises through konserve-lmdb's boring codec (via `konserve-lmdb.pss`)
  gets fully isolated, portable in-store branches -- no ZFS, no mode-B.

  Gated behind the :yggdrasil alias (needs yggdrasil + PSS 0.5.140 on the path)."
  (:require [clojure.test :refer [deftest is testing]]
            [konserve-lmdb.pss :as pss]
            [konserve-lmdb.store]                       ; registers :lmdb backend
            [yggdrasil.storage :as ystore]
            [yggdrasil.convergent.gset :as g]
            [yggdrasil.convergent.durable :as d]
            [yggdrasil.protocols :as p])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(defn- tmp-path []
  (str (Files/createTempDirectory "klmdb-pss" (make-array FileAttribute 0))
       "/store"))

(deftest durable-gset-branches-over-lmdb
  (testing "a durable G-Set over {:backend :lmdb} branches with full isolation"
    (let [cell (atom nil)
          cfg  {:backend :lmdb :path (tmp-path) :id (java.util.UUID/randomUUID)
                :registry (pss/boring-registry (fn [_] @cell))}
          gs   (g/gset "kb" {:store-config cfg} {:sync? true})
          _    (reset! cell (ystore/create-storage (:kv-store gs) {}))
          ;; :shared committed on main
          gs   (g/flush! (g/conj gs :shared {:sync? true}) {:sync? true})
          ;; fork :fa, add :a-only there only
          fa   (p/checkout (p/branch! gs :fa :main {:sync? true}) :fa {:sync? true})
          fa   (g/flush! (g/conj fa :a-only {:sync? true}) {:sync? true})
          main (p/checkout fa :main {:sync? true})]
      (is (= #{:main :fa} (p/branches main {:sync? true})))
      (is (= #{:shared :a-only} (g/elements (p/checkout fa :fa {:sync? true})))
          "fork carries the shared element plus its own")
      (is (= #{:shared} (g/elements main))
          "main is isolated -- :a-only never leaked across the branch")
      (is (= #{:main :fa} (d/load-branches (:kv-store main) cfg {:sync? true}))
          "both branches are registered in the store on disk"))))
