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

  EXPERIMENTAL and ZFS-only for now. A second copy-on-write backend (btrfs)
  would introduce a protocol here; until one exists the surface stays concrete.

  ## Model

  Stores are addressed by a single-segment NAME within a backend's pool/prefix
  namespace; the backend maps a name to its dataset (`<pool>/<prefix>/<name>`)
  and mount path (`<mount-base>/<name>`). Build one with `zfs-backend`.

  ## Privilege -- three mount modes

  snapshot / clone / destroy / list are delegable and run unprivileged under
  `zfs allow`; the only operation that ever needs elevation is mount(2). How it
  is obtained is the backend's `:mount` mode:

    :direct (default)  the process runs `zfs mount` itself -- use when it HAS the
                       rights (running as root, or ZFS delegation on a platform
                       where mount is delegable, e.g. FreeBSD/illumos).
    :sudo              `sudo zfs ...` for every call, plus `sudo chown` to hand
                       the fresh mount back to the caller. Needs passwordless
                       sudo for zfs and chown.
    {:helper PATH}     a narrow, prefix-guarded sudo helper that mounts AND
                       chowns, for an unprivileged process with a vetted broker
                       (see bench/klmdb-zfs-mount.sh). Only mount is elevated;
                       create/clone/destroy still run directly (delegated)."
  (:require [clojure.java.shell :as shell]
            [clojure.string :as str]))

(defn zfs-backend
  "A ZFS fork backend (a plain map). Datasets live at `<pool>/<prefix>/<name>`,
  mounted at `<mount-base>/<name>` -- all three are required. `:mount` selects
  how the (only) privileged step, mount(2), is performed: `:direct` (default,
  the process has the rights), `:sudo`, or `{:helper \"<path>\"}` (a prefix-guarded
  broker). See the namespace docstring."
  [{:keys [pool prefix mount-base mount]
    :or {mount :direct}}]
  (assert (and pool prefix mount-base)
          "konserve-lmdb.fork/zfs-backend needs :pool, :prefix and :mount-base")
  {:type :zfs :pool pool :prefix prefix :mount-base mount-base :mount mount})

(defn- zfs? [backend]
  (when-not (= :zfs (:type backend))
    (throw (ex-info "konserve-lmdb.fork: only the :zfs backend is implemented"
                    {:backend backend}))))

(defn- valid-name?
  "A store name is one plain segment -- the same rail a mount helper enforces,
  so a name can never escape the backend's pool/prefix or inject a flag."
  [name]
  (boolean (re-matches #"[A-Za-z0-9][A-Za-z0-9_-]*" (str name))))

(defn- check! [backend name]
  (zfs? backend)
  (when-not (valid-name? name)
    (throw (ex-info (str "konserve-lmdb.fork: illegal store name " (pr-str name)
                         " -- must match [A-Za-z0-9][A-Za-z0-9_-]*")
                    {:name name}))))

(defn- dataset [{:keys [pool prefix]} name] (str pool "/" prefix "/" name))

(defn store-path
  "Filesystem path for store `name` -- pass to `konserve-lmdb.store/connect-store`.
  Assumes the dataset mounts at `<mount-base>/<name>` (its inherited mountpoint)."
  [backend name]
  (check! backend name)
  (str (:mount-base backend) "/" name))

(defn- sh! [& args]
  (let [{:keys [exit out err]} (apply shell/sh args)]
    (if (zero? exit)
      (str/trim (str out))
      (throw (ex-info (str "konserve-lmdb.fork: command failed: "
                           (str/join " " args) " -- " (str/trim (str err)))
                      {:args (vec args) :exit exit :err err})))))

(defn- sh-tolerant!
  "Run a command that may legitimately exit non-zero when `err` matches one of
  `benign` substrings (e.g. a `create`/`clone` that could not auto-mount as an
  unprivileged user -- the dataset IS created -- or a re-mount/-unmount of a
  dataset already in the target state). Any other failure throws."
  [benign & args]
  (let [{:keys [exit err]} (apply shell/sh args)
        e (str err)]
    (when-not (or (zero? exit) (some #(str/includes? e %) benign))
      (throw (ex-info (str "konserve-lmdb.fork: command failed: "
                           (str/join " " args) " -- " (str/trim e))
                      {:args (vec args) :exit exit :err err})))))

(defn- zcmd
  "The `zfs` invocation prefix. In :sudo mode every zfs call is elevated (the
  process has no delegation); otherwise the delegable ops run directly and only
  mount(2) is elevated (see `mount!`)."
  [backend]
  (if (= :sudo (:mount backend)) ["sudo" "-n" "zfs"] ["zfs"]))

(defn- zfs! [backend & args] (apply sh! (concat (zcmd backend) args)))

(defn- zfs-create-or-clone!
  "A `create`/`clone` that tolerates the unprivileged 'may only be mounted by
  root' non-zero exit (the dataset is created; `mount!` mounts it next). Under
  a privileged mode it auto-mounts and `mount!` then no-ops."
  [backend & args]
  (apply sh-tolerant! ["may only be mounted by root"] (concat (zcmd backend) args)))

(defn- mount!
  "Mount store `name`, elevating only mount(2) per the backend's :mount mode.
  Tolerant of an already-mounted dataset (privileged create/clone auto-mount)."
  [backend name]
  (let [ds (dataset backend name)
        m  (:mount backend)]
    (cond
      (map? m)                                        ; guarded broker: mounts AND chowns
      (sh-tolerant! ["already mounted"] "sudo" "-n" (:helper m) "mount" name)

      (= m :sudo)                                     ; sudo zfs, then hand ownership back
      (do (sh-tolerant! ["already mounted"] "sudo" "-n" "zfs" "mount" ds)
          (let [u (System/getProperty "user.name")]
            (sh! "sudo" "-n" "chown" (str u ":" u) (store-path backend name))))

      :else                                           ; :direct -- the process has the rights
      (sh-tolerant! ["already mounted"] "zfs" "mount" ds))))

(defn- unmount! [backend name]
  (let [ds (dataset backend name)
        m  (:mount backend)
        benign ["not currently mounted" "not a mountpoint"]]
    (cond
      (map? m)    (sh-tolerant! benign "sudo" "-n" (:helper m) "umount" name)
      (= m :sudo) (sh-tolerant! benign "sudo" "-n" "zfs" "unmount" ds)
      :else       (sh-tolerant! benign "zfs" "unmount" ds))))

(defn init-store!
  "Provision a fresh, empty, writable dataset for store `name` and return its
  path. Connect a konserve-lmdb store there yourself."
  [backend name]
  (check! backend name)
  (zfs-create-or-clone! backend "create" (dataset backend name))
  (mount! backend name)
  (store-path backend name))

(defn snapshot!
  "Snapshot store `name`'s current committed state as `tag`; return `tag`."
  [backend name tag]
  (check! backend name)
  (zfs! backend "snapshot" (str (dataset backend name) "@" tag))
  tag)

(defn snapshots
  "Snapshot tags of store `name`, oldest first."
  [backend name]
  (check! backend name)
  (->> (zfs! backend "list" "-t" "snapshot" "-H" "-o" "name" "-s" "creation" "-r"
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
     (zfs-create-or-clone! backend "clone" (str (dataset backend src) "@" tag)
                           (dataset backend dst))
     (mount! backend dst)
     (store-path backend dst))))

(defn destroy!
  "Unmount and destroy store `name` and its own snapshots. A store that is the
  origin of a live fork cannot be destroyed until that fork is destroyed first
  (ZFS keeps the shared blocks alive)."
  [backend name]
  (check! backend name)
  (try (unmount! backend name) (catch Exception _))
  (zfs! backend "destroy" "-r" (dataset backend name))
  nil)

(defn destroy-snapshot!
  "Destroy snapshot `tag` of store `name` (leaving the store itself)."
  [backend name tag]
  (check! backend name)
  (zfs! backend "destroy" (str (dataset backend name) "@" tag))
  nil)

(defn stores
  "Names of all stores directly under the backend's pool/prefix namespace."
  [backend]
  (zfs? backend)
  (let [parent (str (:pool backend) "/" (:prefix backend))]
    (->> (zfs! backend "list" "-H" "-o" "name" "-r" parent)
         str/split-lines
         (remove str/blank?)
         (filter #(and (str/starts-with? % (str parent "/"))
                       (not (str/includes? (subs % (inc (count parent))) "/"))))
         (mapv #(subs % (inc (count parent)))))))
