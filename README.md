# konserve-lmdb

[![Slack](https://img.shields.io/badge/slack-join_chat-brightgreen.svg)](https://clojurians.slack.com/archives/CB7GJAN0L)
[![Clojars](https://img.shields.io/clojars/v/org.replikativ/konserve-lmdb.svg)](https://clojars.org/org.replikativ/konserve-lmdb)
[![CircleCI](https://circleci.com/gh/replikativ/konserve-lmdb.svg?style=shield)](https://circleci.com/gh/replikativ/konserve-lmdb)
[![Last Commit](https://img.shields.io/github/last-commit/replikativ/konserve-lmdb/main.svg)](https://github.com/replikativ/konserve-lmdb/tree/main)

**Note: This library is currently in beta. The API may change in future releases.**

A high-performance [LMDB](https://www.symas.com/lmdb) backend for [konserve](https://github.com/replikativ/konserve) using Project Panama FFI (Java 22+).

## Features

- **Zero-copy reads** via LMDB's memory-mapped architecture
- **Custom binary encoding** optimized for speed (faster than Fressian/Nippy for common types)
- **Two API levels**: Full konserve compatibility or Direct API for maximum performance
- **Lock-free operations**: LMDB provides MVCC, no application-level locking needed
- **Extensible type handlers** for custom serialization

## Requirements

- **Java 22+** (for Project Panama FFI)
- **liblmdb** native library

### Installing LMDB

The library auto-detects common system paths, so usually just installing the package is enough.

#### Ubuntu/Debian

```bash
sudo apt install liblmdb0
```

#### macOS (Homebrew)

```bash
brew install lmdb
```

#### Arch Linux

```bash
sudo pacman -S lmdb
```

#### Building from Source

LMDB is a small, dependency-free C library that compiles in seconds:

```bash
# Clone the official LMDB repository
git clone https://git.openldap.org/openldap/openldap.git
cd openldap/libraries/liblmdb

# Build (produces liblmdb.so and liblmdb.a)
make

# Install system-wide (recommended)
sudo make install
```

#### Custom Library Path

If the library is in a non-standard location, set `KONSERVE_LMDB_LIB`:

```bash
export KONSERVE_LMDB_LIB=/path/to/liblmdb.so
```

### Enabling native access

Loading LMDB is a restricted operation, so without a JVM flag you get:

```
WARNING: A restricted method in java.lang.System has been called
WARNING: Restricted methods will be blocked in a future release unless
         native access is enabled
```

Add the flag to your `:jvm-opts`:

```clojure
:jvm-opts ["--enable-native-access=ALL-UNNAMED"]
```

This is not merely cosmetic. The JVM currently warns; a future release will
refuse, and the store will fail to open rather than print a warning. Every
alias in this repository's own `deps.edn` sets it.

## Usage

Add to your dependencies:

[![Clojars Project](http://clojars.org/org.replikativ/konserve-lmdb/latest-version.svg)](http://clojars.org/org.replikativ/konserve-lmdb)

### Konserve API (Full Compatibility)

```clojure
(require '[konserve-lmdb.store]  ;; Registers the :lmdb backend
         '[konserve.core :as k])

(def config
  {:backend :lmdb
   :path "/tmp/my-store"
   :id #uuid "550e8400-e29b-41d4-a716-446655440000"
   ;; Optional:
   :map-size (* 1024 1024 1024)  ;; Default: 1GB
   :flags 0})

(def store (k/create-store config {:sync? true}))
```

For API usage (assoc, get, multi-assoc, keys, etc.), see the [konserve documentation](https://github.com/replikativ/konserve).

**Features**:
- **Lock-free operations**: LMDB provides MVCC, no application-level locking needed
- **Multi-key operations**: Atomic bulk operations supported
- **Efficient key enumeration**: `keys` uses metadata-only decoding for GC efficiency

### Direct API (Maximum Performance)

For performance-critical code, use the Direct API, which bypasses konserve's
metadata tracking.

**It is bytes in, bytes out — you choose the codec.** The store encodes *keys*,
because it owns ordering; you encode *values*, because you own their semantics.
Any encoder works: boring, nippy, protobuf, or raw bytes you assembled yourself.

```clojure
(require '[konserve-lmdb.store :as lmdb]
         '[boring.core :as boring])

(def store (lmdb/connect-store "/tmp/my-store"))

;; Direct put/get - no metadata wrapper, fastest possible
(lmdb/put store :key (boring/encode {:data "value"}))
(boring/decode (lmdb/get store :key))
;; => {:data "value"}

;; Zero copy: decode-fn sees a ByteBuffer over LMDB's own mapping, inside the
;; read transaction. Consume it -- it is not valid after this returns.
(lmdb/get-decode store :key #(boring/decode (boring/segment-source %)))

;; Batch operations - single transaction
(lmdb/multi-put store {:k1 (boring/encode "v1") :k2 (boring/encode "v2")})
(lmdb/multi-get store [:k1 :k2])
;; => {:k1 #object[[B ...], :k2 #object[[B ...]}

(lmdb/del store :key)

(lmdb/release-store store)
```

**Important**: Direct API and Konserve API use different storage formats and are **not interoperable**. Data written with `lmdb/put` cannot be read with `k/get` and vice versa. Choose one API for each store.

### Ordered Access (format v2)

Keys are stored in **value order**, so range and prefix scans mean something.
konserve's protocols have no range query, so this comes through konserve-lmdb's
own surface.

```clojure
(s/scan store {:from "a" :to "m"})     ; lazy [key value] pairs, :to exclusive
(s/scan-keys store {:prefix ["user"]}) ; keys only -- reads no value pages
(s/scan store {:reverse? true :limit 10})            ; latest 10
(s/scan store {:key-pred #(str/starts-with? % "x")}) ; pushed to the cursor
```

`scan` and `scan-keys` return a **Range**, which is `Seqable`, `IReduceInit`,
`Counted` and `Sequential` — so `reduce`, `transduce`, `into`, `first`, `take`,
`filter`, `some` and `count` all work on it directly. There is no parallel
`range-filter`/`range-count`/`range-some` family to learn, and nothing to close.

```clojure
(reduce (fn [acc [k v]] ...) init (s/scan store {:prefix ["user"]}))
(transduce (map second) + 0 (s/scan store))
(count (s/scan-keys store {:prefix ["user"]}))   ; walks keys only
```

**Range spec**

| key | meaning |
|---|---|
| `:from` / `:to` | bounds, as user keys |
| `:from-inclusive?` | default `true` |
| `:to-inclusive?` | default `false` |
| `:prefix` | tuple keys starting with these elements |
| `:reverse?` | walk descending |
| `:key-pred` | predicate on the decoded key, applied at the cursor |
| `:limit` | max entries |
| `:chunk-size` | entries per read transaction (default 512) |

`:from-inclusive?` and `:to-inclusive?` cover all nine of the usual range types
(`:closed`, `:closed-open`, `:open`, `:open-closed`, `:at-least`,
`:greater-than`, `:at-most`, `:less-than`, `:all`), and `:reverse?` doubles
them.

`:key-pred` is a **pushdown**: a key it rejects never has its value copied out
of the mapping, let alone decoded.

Prefix scans are **exact**: a scan for `["user"]` does not match `["users" 1]`,
because the string terminator lands where `"users"` has its `s`.

Two things worth knowing:

- **A scan is not a consistent snapshot.** It runs as a series of short read
  transactions, so writes landing between chunks are visible. This is
  deliberate: LMDB reuses freed pages only once no older read transaction
  remains, so a scan holding one long-lived transaction pins the freelist and
  the database grows instead of being reclaimed. Tune with `:chunk-size`.
- **These refuse on a v1 store** rather than return a plausible wrong set. v1
  keys sort by (type, length, content), so `"z"` sorts after `"aa"` and
  negative integers sort last.

### Versioned Stores (experimental)

Opt in at creation. Writes then **append a new version** instead of overwriting,
which buys copy-on-write semantics, reads as of a point in the past, and history.

```clojure
(require '[konserve-lmdb.versioned :as v])

(def store (s/connect-store "/tmp/vstore" :versioned? true))

(k/assoc store :a 1 {:sync? true})
(k/assoc store :a 2 {:sync? true})
(k/get store :a nil {:sync? true})        ;; => 2, newest version wins

(v/history (:env store) :a)               ;; => ([2 <bytes>] [1 <bytes>])
(v/as-of   (:env store) :a 1)             ;; the value as of sequence 1
```

It still satisfies `PEDNKeyValueStore` — "newest version wins" is a faithful
implementation of a mutable document interface. `-dissoc` writes a **tombstone**
rather than removing, so a reader holding a pin from before the delete still
sees the value; the key reads as absent and is not listed by `keys`.

**Versions are ordered by a store sequence, not a clock.** A timestamp would be
part of the key, so two writes in the same millisecond would collide on one key
and the second would silently overwrite the first — and a skewed clock across
processes could write a later value at an earlier position, where `get` would
never find it.

#### Garbage collection

Every write grows the store and nothing shrinks it until GC runs. That is
inherent to copy-on-write, so **GC is part of the feature, not an optional
extra** — especially since LMDB never returns freed pages to the OS, making
pre-GC bloat a permanent high-water mark on the file.

```clojure
;; :max-pin-age-ms bounds how long a pin can hold back collection.
(def registry (v/pin-registry {:max-pin-age-ms 60000}))

;; Hold a pin while reading the past; GC will not collect under it.
(v/with-pin [pin registry current-seq]
  (v/as-of (:env store) :a pin))

;; Mark runs in read transactions, split across key ranges and marked
;; concurrently. Only the sweep takes the write lock, in short batches.
(v/gc! (:env store) registry current-seq
       {:parallelism 4     ; mark threads
        :batch-size  1000  ; deletions per write transaction
        :cutoff      50000}) ; bound one pass over a bloated store
;; => {:scanned 1200 :collected 1150 :skipped 0}
```

**Mark and sweep are separate**, which is what keeps the pause small. Marking
never blocks the writer; the ordered keyspace lets it be split across ranges and
run in parallel, with split points snapped to group boundaries so no version
group is ever half-judged. The sweep re-checks before deleting a whole group,
since the single writer may have committed a new version between mark and
sweep — those groups are skipped and reported in `:skipped`.

`:cutoff` bounds a single pass, so a first collection over a badly bloated store
can be run in slices rather than one enormous transaction. Repeated slices
converge to the same result.

#### Returning space to the OS

`gc!` frees pages for LMDB to **reuse**; the file itself never shrinks. To
actually reclaim disk:

```clojure
(n/compact-to! (:env store) "/path/new")
```

This copies the environment omitting free pages. It runs in a read transaction
so it does **not** block writers, but the copy is a snapshot — writes landing
during it are not included. Needs room for both copies, and per `lmdb.h` it
fails outright if the environment has suffered a page leak.

This copy-and-swap is inherent to LMDB: a copy-on-write B-tree with no
background compaction cannot shrink in place. An LSM store like RocksDB
compacts in the background instead, and pays read amplification for it.

The rule: delete every version strictly older than the newest version at or
below the watermark, where the watermark is the oldest live pin (or the current
sequence when none is live).

This is much simpler than tombstone collection in a CRDT, where you cannot drop
a tombstone until you know every replica has seen the delete — that needs causal
stability, hence coordination. Here there is a single writer and a total order,
so the safe point is a local computation.

Three things to know:

- **A leaked pin stalls the watermark**, and since LMDB never returns space
  that is an unrecoverable disk commitment. Use `with-pin`, which releases in a
  `finally`, and set `:max-pin-age-ms` so a pin leaked by a crash eventually
  lapses. An expired pin then **fails loudly** on use rather than quietly
  serving state GC may already have collected.
- **The pin registry is in-process.** A pin held in another process is invisible,
  so multi-process deployments must not run GC unattended.

### Migrating a v1 store

Stores created before format v2 keep working, with a warning at connect. To get
ordered access, migrate:

```clojure
(require '[konserve-lmdb.migrate :as mig])

(mig/migrate-store! "/path/old" "/path/new"
                    :type-handlers my-buffer-handlers  ; to READ v1 custom types
                    :registry      my-boring-registry  ; to WRITE them back
                    :progress-fn   (fn [n] (println n "entries")))
;; => {:entries 12345 :verified true}
```

This **copies to a new store** and leaves the source untouched — not caution,
necessity. An in-place migration would mix old- and new-encoded keys in one
database with no way to tell them apart (every v2 tag is also a valid v1 tag),
so a crashed run would be unrecoverable.

Swap and delete the source once you are satisfied.

### Configuration Options

**Environment Flags** (combine with `bit-or`):

```clojure
(require '[konserve-lmdb.native :as n])

;; Example with flags
(def config
  {:backend :lmdb
   :path "/tmp/my-store"
   :id #uuid "550e8400-e29b-41d4-a716-446655440000"
   :flags (bit-or n/MDB_NORDAHEAD n/MDB_NOTLS)
   :type-handlers registry})  ; Custom type handlers
```

**Environment Flags:**

- `n/MDB_NORDAHEAD` - Don't use read-ahead; reduces memory pressure for large datasets
- `n/MDB_RDONLY` - Open in read-only mode; allows concurrent reading while another process writes
- `n/MDB_NOSYNC` - Don't fsync after commit; faster but less durable (use for ephemeral data)
- `n/MDB_WRITEMAP` - Use writeable mmap; faster for RAM-fitting DBs but less crash-safe
- `n/MDB_MAPASYNC` - Async flushes when using WRITEMAP; requires explicit `sync` for durability
- `n/MDB_NOTLS` - Disable thread-local storage; needed for apps with many user threads on few OS threads

Flags can be combined with `bit-or`:

```clojure
(lmdb/connect-store path :flags (bit-or n/MDB_NORDAHEAD n/MDB_NOSYNC))
```

### LMDB Best Practices & Caveats

LMDB is a powerful but low-level storage engine. Here are important considerations:

#### Do NOT Use LMDB On Network Filesystems

LMDB uses memory-mapped files and POSIX locking. **Never** store LMDB databases on NFS, CIFS, or other network/remote filesystems - this will cause data corruption.

#### Database File Growth

LMDB's database file **never shrinks automatically**. Deleted data frees pages internally for reuse, but the file size remains. To reclaim space, copy the database with compaction:

```bash
mdb_copy -c /path/to/db /path/to/compacted-db
```

#### Map Size Configuration

Set `map-size` large enough for your expected data. LMDB pre-allocates virtual address space (not physical memory). On 64-bit systems, setting 100GB+ is safe and recommended for growing databases:

```clojure
(lmdb/connect-store path :map-size (* 100 1024 1024 1024)) ; 100GB
```

#### Long-Running Processes

For servers running continuously, be aware that:

1. **Stale readers** - If a read transaction is abandoned (e.g., thread dies), it prevents space reuse until detected. LMDB has `mdb_reader_check()` but it's not exposed here yet.

2. **Keep transactions short** - Long-lived read transactions prevent freed pages from being reclaimed, causing database growth. The konserve and Direct APIs handle this correctly with short-lived transactions.

#### MDB_WRITEMAP Warning

While `MDB_WRITEMAP` is faster, it has risks:
- Buggy code can corrupt the database by writing to mapped memory
- Filesystem errors may crash the process instead of returning errors
- Use only when performance is critical and you have good backups

#### Thread Safety

LMDB environments are thread-safe. You can share a single store across all threads. However:
- Write transactions are serialized (one at a time)
- Read transactions provide MVCC isolation
- Don't pass cursors between threads

### Custom Type Handlers

For custom types (e.g., datahike's Datom), register type handlers:

```clojure
(require '[konserve-lmdb.buffer :as buf])

;; Create a handler for your type
(def my-handler
  (reify buf/ITypeHandler
    (type-tag [_] 0x20)           ; Tags 0x10-0xFF for custom types
    (type-class [_] MyRecord)
    (encode-type [_ buf value encode-fn]
      ;; Write fields to buf
      (.putLong buf (:id value))
      (encode-fn buf (:data value)))  ; Recursive encoding
    (decode-type [_ buf decode-fn]
      ;; Read fields from buf
      (->MyRecord (.getLong buf)
                  (decode-fn buf)))))

;; Create registry and pass to store
(def registry (buf/create-handler-registry [my-handler] {}))
(def store (lmdb/connect-store "/tmp/store" :type-handlers registry))
```

## Performance

Benchmarks comparing konserve-lmdb against datalevin's raw KV API.

**Test setup**: 1000 entries, ~50 bytes per value (map with UUID, timestamp, counter)

| Operation   | Native | Direct | Konserve | Datalevin |
|-------------|--------|--------|----------|-----------|
| Single Put  | 557K   | 448K   | 232K     | 347K      |
| Single Get  | 1.43M  | 1.06M  | 699K     | 768K      |
| Batch Put   | 3.52M  | 1.31M  | 375K     | 893K      |

*Operations per second, measured with criterium*

**Key findings**:
- **Direct API is faster than datalevin** for all operations
- Konserve API adds ~1-2µs overhead per operation for metadata tracking
- Batch operations are 3-10x faster than sequential puts

Run benchmarks yourself:

```bash
clojure -M:bench
```

## API Reference

### Store Management

**Multimethod API (konserve.core)**:
- `(k/create-store config)` - Create/open an LMDB store via multimethod dispatch
- `(k/connect-store config)` - Connect to existing LMDB store (same as create for LMDB)
- `(k/store-exists? config)` - Check if store directory exists
- `(k/delete-store config)` - Delete store and all data

**Direct API (konserve-lmdb.store)**:
- `(lmdb/connect-store path & opts)` - Create/open an LMDB store directly
- `(lmdb/release-store store)` - Close the store
- `(lmdb/delete-store path)` - Delete store and all data

### Direct API (High Performance)

Bytes in, bytes out — the caller owns value encoding.

- `(put store key value-bytes)` - Store bytes at key
- `(get store key)` - Get value bytes by key, or nil
- `(get-decode store key decode-fn)` - Zero-copy read; `decode-fn` gets a ByteBuffer valid only for the call
- `(del store key)` - Delete key
- `(multi-put store kvs)` - Store multiple `[key value-bytes]` pairs atomically
- `(multi-get store keys)` - Get multiple values as bytes

### Konserve Protocols

The store implements all standard konserve protocols:
- `PEDNKeyValueStore` - get-in, assoc-in, update-in, dissoc
- `PBinaryKeyValueStore` - bassoc, bget
- `PKeyIterable` - keys enumeration
- `PMultiKeyEDNValueStore` - multi-get, multi-assoc, multi-dissoc
- `PLockFreeStore` - indicates MVCC-based concurrency

## Development

```bash
# Run tests
clojure -M:test

# Run benchmarks
clojure -M:bench

# Format code
clojure -M:ffix

# Build jar
clojure -T:build jar
```

## License

Copyright © 2025 Christian Weilbach

Licensed under Eclipse Public License 2.0 (see [LICENSE](LICENSE)).
