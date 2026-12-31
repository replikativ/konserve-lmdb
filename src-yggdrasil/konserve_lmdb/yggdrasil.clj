(ns konserve-lmdb.yggdrasil
  "OPTIONAL yggdrasil adapter: a konserve-lmdb store per branch, where a ZFS
  copy-on-write clone IS a branch and a snapshot IS a commit (via
  `konserve-lmdb.fork`).

  This is the PHYSICAL temporal system for konserve-lmdb -- distinct from
  yggdrasil's `durable` CRDTs, which give portable, logical branching over a
  single konserve-lmdb store. Here each branch is its own store on its own ZFS
  dataset, so a branch is an O(1) whole-store fork and a commit is a filesystem
  snapshot. The commit DAG (parents, history, common-ancestor) lives IN each
  store under a reserved key, so a fork inherits its ancestors' commit ids and
  cross-branch `common-ancestor` is a plain set intersection.

  No merge (ZFS has no three-way merge, and an LMDB file can't be merged by
  copy); `:mergeable` is advertised false. Needs yggdrasil on the classpath --
  loaded only under the :yggdrasil alias.

  Build a system with `init!` over a `konserve-lmdb.fork` backend, then drive it
  through the yggdrasil protocols. Entry helpers (`write-entry`/`read-entry`/
  `count-entries`/`delete-entry`/`close!`) are for the compliance fixture."
  (:require [yggdrasil.protocols :as p]
            [yggdrasil.types :as t]
            [konserve-lmdb.fork :as fork]
            [konserve-lmdb.store :as s]
            [konserve.core :as k]
            [clojure.string :as str]))

(def ^:private log-key ::commit-log)

(defn- fork-name [{:keys [system-name]} branch] (str system-name "-" (name branch)))

(defn- store-of
  "Open (and cache) the konserve-lmdb store for `sys`'s current branch."
  [{:keys [backend branch stores] :as sys}]
  (let [kb (keyword branch)]
    (or (get @stores kb)
        (let [st (s/connect-store (fork/store-path backend (fork-name sys branch)))]
          (swap! stores assoc kb st)
          st))))

(defn- read-log [store] (or (k/get store log-key nil {:sync? true}) {:head nil :commits {}}))
(defn- write-log! [store log] (k/assoc store log-key log {:sync? true}))

(defn- ancestor-walk
  "Commit ids reachable from `id` via :parents, newest-first, deduped."
  [commits id]
  (loop [frontier (if id [id] []) out [] seen #{}]
    (if-let [x (first frontier)]
      (if (seen x)
        (recur (rest frontier) out seen)
        (recur (into (vec (rest frontier)) (get-in commits [x :parents]))
               (conj out x) (conj seen x)))
      out)))

(def ^:private deletion-list?
  ;; 0.4 changed the meaning of the positional argument before 0.5
  ;; introduced SweepContract. A missing guard alone cannot identify the
  ;; old API. Require its exact declaration and refuse missing metadata.
  (and (not (ns-resolve 'yggdrasil.protocols 'SweepContract))
       (not (ns-resolve 'yggdrasil.types 'deleted-snapshot-ids))
       (= '([this snapshot-ids] [this snapshot-ids opts])
          (:arglists (meta #'p/gc-sweep!)))))

(declare ->ZfsBranchSystem)

(defn- all-commits
  "The commit map merged across EVERY branch's store. Physical forks keep their
  own commit-log, so cross-branch ancestry (common-ancestor of commits on
  different branches) needs the union -- consistent because a fork copies its
  ancestors' commit ids, so a shared id maps to the same commit everywhere."
  [sys]
  (reduce (fn [acc b]
            (merge acc (:commits (read-log (store-of (assoc sys :branch (clojure.core/name b)))))))
          {}
          (p/branches sys)))

(defrecord ZfsBranchSystem [backend system-name branch stores]
  p/SystemIdentity
  (system-id [_] (str "konserve-lmdb-zfs:" system-name))
  (system-type [_] :konserve-lmdb-zfs)
  (capabilities [_]
    ;;                    snap branch graph merge overlay watch gc addr commit
    (t/->Capabilities     true true true false false false deletion-list? true true))

  p/Snapshotable
  (snapshot-id [this] (:head (read-log (store-of this))))
  (parent-ids [this]
    (let [log (read-log (store-of this))]
      (or (get-in log [:commits (:head log) :parents]) #{})))
  (as-of [this snap-id] (p/as-of this snap-id nil))
  (as-of [this snap-id _opts]
    ;; a handle; materialise a read view with fork/fork! from this snapshot.
    (str (fork-name this branch) "@" snap-id))
  (snapshot-meta [this snap-id] (p/snapshot-meta this snap-id nil))
  (snapshot-meta [this snap-id _opts]
    (when-let [c (get-in (read-log (store-of this)) [:commits (str snap-id)])]
      {:snapshot-id (str snap-id) :parent-ids (:parents c)
       :timestamp (:timestamp c) :message (:message c)}))

  p/Branchable
  (branches [this] (p/branches this nil))
  (branches [_ _opts]
    (let [pre (str system-name "-")]
      (->> (fork/stores backend)
           (filter #(str/starts-with? % pre))
           (map #(keyword (subs % (count pre))))
           set)))
  (current-branch [_] (keyword branch))
  (branch! [this name] (p/branch! this name branch nil))
  (branch! [this name from] (p/branch! this name from nil))
  (branch! [this name from _opts]
    ;; O(1) COW clone of the source branch's whole store; STAYS on current.
    (fork/fork! backend (fork-name this (clojure.core/name from))
                (fork-name this (clojure.core/name name)))
    this)
  (delete-branch! [this name] (p/delete-branch! this name nil))
  (delete-branch! [this name _opts]
    (let [kb (keyword name)]
      (when-let [st (get @stores kb)] (try (s/release-store st) (catch Exception _)) (swap! stores dissoc kb))
      (fork/destroy! backend (fork-name this (clojure.core/name name)))
      this))
  (checkout [this name] (p/checkout this name nil))
  (checkout [this name _opts]
    (when-not (contains? (p/branches this) (keyword name))
      (throw (ex-info (str "konserve-lmdb.yggdrasil: no such branch " name)
                      {:branch name :branches (p/branches this)})))
    (assoc this :branch (clojure.core/name name)))   ; new value, shared store cache

  p/Graphable
  (history [this] (p/history this {}))
  (history [this opts]
    (let [log (read-log (store-of this))
          h (ancestor-walk (:commits log) (:head log))]
      (vec (if-let [l (:limit opts)] (take l h) h))))
  (ancestors [this snap-id] (p/ancestors this snap-id nil))
  (ancestors [this snap-id _opts]
    (vec (rest (ancestor-walk (all-commits this) (str snap-id)))))
  (ancestor? [this a b] (p/ancestor? this a b nil))
  (ancestor? [this a b _opts]
    (contains? (set (rest (ancestor-walk (all-commits this) (str b))))
               (str a)))
  (common-ancestor [this a b] (p/common-ancestor this a b nil))
  (common-ancestor [this a b _opts]
    (let [commits (all-commits this)
          bs (set (ancestor-walk commits (str b)))]
      (first (filter bs (ancestor-walk commits (str a))))))
  (commit-graph [this] (p/commit-graph this nil))
  (commit-graph [this _opts]
    (let [log (read-log (store-of this)) commits (:commits log)]
      {:nodes (into {} (map (fn [[id c]]
                              [id {:parent-ids (:parents c)
                                   :meta {:timestamp (:timestamp c) :message (:message c)}}])
                            commits))
       :branches {(keyword branch) (:head log)}
       :roots (set (for [[id c] commits :when (empty? (:parents c))] id))}))
  (commit-info [this snap-id] (p/commit-info this snap-id nil))
  (commit-info [this snap-id _opts]
    (when-let [c (get-in (read-log (store-of this)) [:commits (str snap-id)])]
      {:parent-ids (:parents c) :timestamp (:timestamp c) :message (:message c)}))

  p/Committable
  (commit! [this] (p/commit! this nil nil))
  (commit! [this message] (p/commit! this message nil))
  (commit! [this message _opts]
    (let [store (store-of this)
          log (read-log store)
          id (str (java.util.UUID/randomUUID))
          parents (if (:head log) #{(:head log)} #{})]
      (write-log! store (-> log
                            (assoc :head id)
                            (assoc-in [:commits id]
                                      {:parents parents :message (or message "")
                                       :timestamp (System/currentTimeMillis)})))
      (fork/snapshot! backend (fork-name this branch) id)   ; physical recoverable point
      this))

  p/Addressable
  (working-path [this] (fork/store-path backend (fork-name this branch))))

;; Keep the optional deletion-list adapter off retention classpaths,
;; including direct protocol calls that bypass the coordinator.
(when deletion-list?
  (extend-type ZfsBranchSystem
    p/GarbageCollectable
    (gc-roots [this]
      (->> (p/branches this)
           (map (fn [b] (:head (read-log (store-of (assoc this :branch (name b)))))))
           (remove nil?)
           set))
    (gc-sweep!
      ([this ids] (p/gc-sweep! this ids nil))
      ([{:keys [backend system-name] :as this} ids opts]
       (let [want (set (map str ids))
             reclaimed (atom 0)]
         (when-not (:dry-run? opts)
           (doseq [b (p/branches this)
                   :let [bn (fork-name this (name b))]
                   tag (fork/snapshots backend bn)
                   :when (contains? want (str tag))]
             ;; A live clone origin can refuse destruction. Propagate
             ;; the failure so a coordinator cannot record success.
             (fork/destroy-snapshot! backend bn (str tag))
             (swap! reclaimed inc)))
         {:system-id system-name :reclaimed @reclaimed})))))

;; ---------------------------------------------------------------------------
;; Lifecycle + entry helpers (the compliance fixture uses these).
;; ---------------------------------------------------------------------------

(defn create
  "Wrap an already-provisioned system (its `main` store must exist)."
  [backend system-name]
  (->ZfsBranchSystem backend system-name "main" (atom {})))

(defn init!
  "Provision a fresh system: create + mount its `main` store. Returns the system."
  [backend system-name]
  (fork/init-store! backend (str system-name "-main"))
  (create backend system-name))

(defn write-entry [sys k v] (k/assoc (store-of sys) k v {:sync? true}) sys)
(defn read-entry  [sys k]   (k/get (store-of sys) k nil {:sync? true}))
(defn delete-entry [sys k]  (k/dissoc (store-of sys) k {:sync? true}) sys)
(defn count-entries [sys]
  (->> (k/keys (store-of sys) {:sync? true})
       (map #(if (map? %) (:key %) %))
       (remove #{log-key})
       count))
(defn close!
  "Release every open branch store held by this system."
  [{:keys [stores]}]
  (doseq [[_ st] @stores] (try (s/release-store st) (catch Exception _)))
  (reset! stores {}))

(defn destroy!
  "Tear down a whole system: release stores and destroy every branch dataset.
  Retries so COW forks are destroyed before the origins they depend on."
  [sys]
  (close! sys)
  (let [{:keys [backend system-name]} sys
        pre (str system-name "-")]
    (loop [tries 8]
      (let [left (filter #(str/starts-with? % pre) (fork/stores backend))]
        (when (seq left)
          (doseq [n left] (try (fork/destroy! backend n) (catch Exception _)))
          (when (and (pos? tries)
                     (seq (filter #(str/starts-with? % pre) (fork/stores backend))))
            (recur (dec tries))))))))
