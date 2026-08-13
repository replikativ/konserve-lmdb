(ns konserve-lmdb.fork
  "EXPERIMENTAL. Physical, O(1) fork of a WHOLE konserve-lmdb store via
  filesystem copy-on-write (ZFS clone today).

  A fork duplicates the entire store -- every key, and for a datahike backend
  its whole index and history -- in constant time, the copies sharing blocks
  until they diverge. It is orthogonal to konserve-lmdb's in-store history
  (mode-B versions) and to logical CRDT branching (yggdrasil `durable`): those
  version VALUES inside one store; this forks the physical bytes. So it is the
  cheap way to spin up a read replica, a throwaway experiment, or a physical
  backup of a live store.

  LMDB survives a filesystem snapshot even while OPEN -- its dual meta page plus
  fsync-on-commit mean a snapshot always lands on a committed B-tree root -- so
  forking a live store captures its last committed state, consistently. Sync
  your writes first if you need a particular one included.

  ## Stability

  This namespace is EXPERIMENTAL and may change: it is ZFS-only and leans on an
  external, prefix-guarded mount helper, so it is not yet a general capability.
  A second copy-on-write backend (btrfs) would introduce a protocol here; until
  one exists the surface stays deliberately concrete rather than abstract.

  ## Model

  Stores are addressed by a single-segment NAME within a backend's pool/prefix
  namespace; the backend maps a name to its dataset (`<pool>/<prefix>/<name>`)
  and mount path (`<mount-base>/<name>`). Build one with `zfs-backend`.

  ## Privilege

  snapshot / clone / destroy are delegated (unprivileged under `zfs allow`).
  Only mount(2) needs root, through a narrow, prefix-guarded helper
  (`bench/klmdb-zfs-mount.sh`) that can name nothing outside the sandbox and
  hands the fresh mount back to the caller (chown). Pass its path to `zfs-backend`."
  (:require [clojure.java.shell :as shell]
            [clojure.string :as str]))

(defn zfs-backend
  "A ZFS fork backend (a plain map). `:helper` is the path to the prefix-guarded
  mount helper (`bench/klmdb-zfs-mount.sh`). `:pool`/`:prefix`/`:mount-base` name
  the delegated sandbox: datasets at `<pool>/<prefix>/<name>`, mounted at
  `<mount-base>/<name>`."
  [{:keys [pool prefix mount-base helper]
    :or {pool "rpool" prefix "klmdb-lab" mount-base "/klmdb-lab"}}]
  (assert helper "konserve-lmdb.fork/zfs-backend needs :helper (the mount-helper path)")
  {:type :zfs :pool pool :prefix prefix :mount-base mount-base :helper helper})

(defn- zfs? [backend]
  (when-not (= :zfs (:type backend))
    (throw (ex-info "konserve-lmdb.fork: only the :zfs backend is implemented"
                    {:backend backend}))))

(defn- valid-name?
  "A store name is one plain segment -- the same rail the mount helper enforces,
  so a name can never escape the backend's pool/prefix."
  [name]
  (boolean (re-matches #"[A-Za-z0-9][A-Za-z0-9_-]*" (str name))))

(defn- check! [backend name]
  (zfs? backend)
  (when-not (valid-name? name)
    (throw (ex-info (str "konserve-lmdb.fork: illegal store name " (pr-str name)
                         " -- must match [A-Za-z0-9][A-Za-z0-9_-]*")
                    {:name name}))))

(defn- dataset [{:keys [pool prefix]} name] (str pool "/" prefix "/" name))

(defn- sh! [& args]
  (let [{:keys [exit out err]} (apply shell/sh args)]
    (if (zero? exit)
      (str/trim (str out))
      (throw (ex-info (str "konserve-lmdb.fork: command failed: "
                           (str/join " " args) " -- " (str/trim (str err)))
                      {:args (vec args) :exit exit :err err})))))

(defn- sh-cow!
  "Run a `zfs create`/`clone` that succeeds but exits non-zero ONLY because it
  could not auto-mount as an unprivileged user -- the dataset IS created, and the
  guarded helper mounts it in the next step. Any other failure still throws."
  [& args]
  (let [{:keys [exit err]} (apply shell/sh args)]
    (when-not (or (zero? exit)
                  (str/includes? (str err) "may only be mounted by root"))
      (throw (ex-info (str "konserve-lmdb.fork: command failed: "
                           (str/join " " args) " -- " (str/trim (str err)))
                      {:args (vec args) :exit exit :err err})))))

(defn store-path
  "Filesystem path for store `name` -- pass to `konserve-lmdb.store/connect-store`."
  [backend name]
  (check! backend name)
  (str (:mount-base backend) "/" name))

(defn init-store!
  "Provision a fresh, empty, writable dataset for store `name` and return its
  path. Connect a konserve-lmdb store there yourself."
  [backend name]
  (check! backend name)
  (sh-cow! "zfs" "create" (dataset backend name))      ; delegated; does not auto-mount unprivileged
  (sh! "sudo" "-n" (:helper backend) "mount" name)     ; mount + chown to caller
  (store-path backend name))

(defn snapshot!
  "Snapshot store `name`'s current committed state as `tag`; return `tag`."
  [backend name tag]
  (check! backend name)
  (sh! "zfs" "snapshot" (str (dataset backend name) "@" tag))
  tag)

(defn snapshots
  "Snapshot tags of store `name`, oldest first."
  [backend name]
  (check! backend name)
  (->> (sh! "zfs" "list" "-t" "snapshot" "-H" "-o" "name" "-s" "creation" "-r"
            (dataset backend name))
       str/split-lines
       (remove str/blank?)
       (mapv #(second (str/split % #"@" 2)))))

(defn fork!
  "Physically fork store `src` into a new writable store `dst` (O(1) COW clone),
  from `src`'s latest committed state or a specific snapshot `tag`. Returns dst's
  path. `dst` is fully independent -- writes to either do not affect the other.
  Sync or close `src` first if a specific write must be included."
  ([backend src dst] (fork! backend src nil dst))
  ([backend src tag dst]
   (check! backend src) (check! backend dst)
   (let [tag (or tag (snapshot! backend src (str "fork-" dst)))]
     (sh-cow! "zfs" "clone" (str (dataset backend src) "@" tag) (dataset backend dst))
     (sh! "sudo" "-n" (:helper backend) "mount" dst)     ; mount + chown the clone
     (store-path backend dst))))

(defn destroy!
  "Unmount and destroy store `name` and its own snapshots. A store that is the
  origin of a live fork cannot be destroyed until that fork is destroyed first
  (ZFS keeps the shared blocks alive)."
  [backend name]
  (check! backend name)
  (try (sh! "sudo" "-n" (:helper backend) "umount" name) (catch Exception _))
  (sh! "zfs" "destroy" "-r" (dataset backend name))
  nil)

(defn destroy-snapshot!
  "Destroy snapshot `tag` of store `name` (leaving the store itself)."
  [backend name tag]
  (check! backend name)
  (sh! "zfs" "destroy" (str (dataset backend name) "@" tag))
  nil)

(defn stores
  "Names of all stores directly under the backend's pool/prefix namespace."
  [backend]
  (zfs? backend)
  (let [parent (str (:pool backend) "/" (:prefix backend))]
    (->> (sh! "zfs" "list" "-H" "-o" "name" "-r" parent)
         str/split-lines
         (remove str/blank?)
         (filter #(and (str/starts-with? % (str parent "/"))
                       (not (str/includes? (subs % (inc (count parent))) "/"))))
         (mapv #(subs % (inc (count parent)))))))
