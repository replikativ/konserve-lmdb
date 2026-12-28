# datahike document index (`konserve-lmdb.datahike`)

> **Experimental.** This is pure konserve-lmdb + datahike; the adapter does not
> currently expose the repository's separate ZFS physical-fork optimization.
> Behind the `:datahike` deps alias, and the API may change.

datahike (like Datomic) restricts attribute values to **scalars**, and its AVET
indexes those scalars — but it cannot look *inside* a structured value. This
namespace turns a datahike attribute into a **queryable EDN document**: the whole
document is stored as one [boring](https://github.com/replikativ/boring) blob, and
selected nested paths are indexed so datalog can query into it. It makes datahike
usable as a document store, with the documents still living in the same database.

## How it works

Declare the attribute `:db.type/bytes` + `:db.secondary/only true` and store the
boring-encoded document under it. Under `:db.secondary/only`, datahike keeps only
a **content hash** in the primary EAVT/AEVT/AVET and hands the **full value** to
this index — so the document lives only here, and the primary stays lean. (This
holds under schema-on-write: a `:db.type/bytes` value passes validation, and
`hasch` over the bytes is content-stable, so identical documents dedup and a
retraction re-finds them by hash.)

Each immutable index generation is its own navigable konserve-lmdb store, so
reads project zero-copy. Datahike's commit record names the exact generation;
there is no adapter-owned mutable branch or `latest` pointer. Four key ranges:

| Key | Value | Purpose |
|---|---|---|
| `[:idx <path> <value> <eid>]` | `<hash>` | **ordered** path index — the LMDB B-tree; range/equality queries into documents |
| `[:doc <hash>]` | the decoded document | whole-doc read + zero-copy field projection |
| `[:e <eid>]` | `<hash>` | eid → doc (backup, update, retract) |
| `[:rc <hash>]` | refcount | blob GC |

`<hash>` is `(str (hasch/uuid bytes))`, the same hash datahike stores in the
primary. Only the `[:idx …]` range is order-preserving (LMDB's strength); the
`[:doc …]` range is content-addressed (dedup, random keys).

## Setup

```clojure
(require '[datahike.api :as d]
         '[konserve-lmdb.datahike :as kd])

;; 1. the document attribute, secondary-only, + a covering index
(d/transact conn
  [{:db/ident :doc/data
    :db/valueType :db.type/bytes
    :db/cardinality :db.cardinality/one
    :db.secondary/only true}
   {:db/ident :idx/docs
    :db.secondary/type kd/index-type          ; :konserve-lmdb.datahike/ordered
    :db.secondary/attrs [:doc/data]
    :db.secondary/config {:path "/data/klmdb-docs"
                          :index-paths [[:address :city] [:name] [:age] [:tags]]}}])

;; 2. store documents (encode-doc gives content-stable bytes)
(d/transact conn [{:doc/data (kd/encode-doc {:name "Ada" :age 30
                                             :address {:city "Berlin"}
                                             :tags ["clojure" "lmdb"]})}])
```

`:index-paths` are the nested paths you can query on; a path landing on a
sequential value indexes **each element** (so `[:tags]` supports contains-queries).

## Querying

Each capability maps to one konserve-lmdb primitive.

### Filter — query into the document (`scan-keys`, ordered)

```clojure
;; equality on a nested path -> entity ids
(d/q '[:find [?e ...] :where
       [(konserve-lmdb.datahike/doc= :idx/docs [:address :city] "Berlin") [[?e]]]] db)

;; range on a nested path, ordered, binding the value
(d/q '[:find ?v ?e :where
       [(konserve-lmdb.datahike/doc-range :idx/docs [:age] 30 60) [[?e ?v]]]] db)

;; contains: [:tags] indexed each element
(d/q '[:find [?e ...] :where
       [(konserve-lmdb.datahike/doc= :idx/docs [:tags] "clojure") [[?e]]]] db)
```

### Join — guided by the EntityBitSet

`doc=` returns a RoaringBitmap of entity ids; datahike stores it and narrows the
scan of every other clause on that entity var — the same join-guidance used with
other secondary indices. A `doc=` clause composes with primary-attribute clauses
and with other `doc=` clauses for free:

```clojure
(d/q '[:find [?n ...] :where
       [(konserve-lmdb.datahike/doc= :idx/docs [:address :city] "Berlin") [[?e]]]
       [?e :person/name ?n]] db)          ; :person/name is an ordinary attribute
```

### Project in datalog — bind an un-indexed field (`project`, zero-copy)

```clojure
;; for every Berlin document, bind its (un-indexed) :name, read zero-copy
(d/q '[:find [?v ...] :where
       [(konserve-lmdb.datahike/doc-project :idx/docs [:address :city] "Berlin" [:name]) [[?e ?v]]]] db)
```

### Read one field / the whole document (`project` / decode)

```clojure
(def idx (get-in @conn [:secondary-indices :idx/docs]))
(kd/project-field  idx eid [:address :city])          ; zero-copy, no full decode
(kd/project-fields idx eid [[:name] [:age]])
(kd/read-doc       idx eid)                            ; whole decoded document
```

### Aggregate — group-by / count / sum / … (`project-reduce`, one pass)

```clojure
;; whole-collection reduce, projecting only the named fields
(kd/aggregate idx [[:age]] (fn [acc [a]] (+ acc (double a))) 0.0)

;; group-by + aggregates over the whole collection (one project-reduce pass)
(kd/query-aggregate idx {:group [:city] :agg [[:count :city] [:avg :age]]})
;; => [{:city "Berlin" :count 2 :avg 40.0} ...]

;; ...optionally filtered first, via the ordered path index
(kd/query-aggregate idx {:where {:path [:address :city] :eq "Berlin"}
                         :group [:dept] :agg [[:count :dept] [:sum :salary]]})
```

Aggregating a document field is a **full zero-copy scan** of the collection — not
an indexed lookup. There is no AVET for a field buried inside a blob, so this is
the price (and the ability) of the document model: `project-reduce` visits every
document but reads only the named fields. For heavy analytical aggregates over a
few columns, a columnar engine (e.g. stratum) is the right tool; this is for
aggregating documents you are already storing. `-columnar-aggregate` is also
implemented, so datahike *can* route an aggregate down here once its planner
learns about document-path columns (not wired in the current build).

Because every document shares the `[:doc …]` prefix, a whole-collection
aggregate is one contiguous zero-copy scan. A **filtered** aggregate/projection
(WHERE + SELECT) instead does per-matched-document point reads, since matched
hashes are scattered — still zero-copy per field, just not a single scan.

## Durability & branching

The index implements Datahike's prepared immutable-generation protocol. A
transaction builds privately from the exact generation named by its input DB,
seals and verifies a new generation, and only Datahike's primary root publishes
its key-map. Failed primary commits abort the private generation; ambiguous
commits retain it until authoritative GC can reconcile the primary roots.
Branches therefore diverge by storing different exact generation ids, without
moving or sharing an adapter-owned mutable pointer.

The portable implementation currently makes a full, consistent LMDB
`compact!` copy for every transaction that changes a document. This is O(n)
write amplification and is deliberately reported as
`:generation-strategy :full-lmdb-compact-copy` in the key-map. A future ZFS or
reflink optimization may replace the physical copy, but `:fork` is currently
rejected: physical snapshots must preserve this same immutable identity and
publication protocol before they are exposed here.

The LMDB generations use `:storage-owner :external`, so Datahike's konserve GC
does not delete them. **External generation collection is currently disabled.**
`gc-generations!` fails with `:gc-coordinator-required`: an arbitrary caller-set
of ids is not evidence that every Datahike branch, durable pin, historical root,
and ambiguous commit was included. Konserve's canonical per-store `gc-guard`
correctly fences in-process writers, but it cannot manufacture an authoritative
cross-process root snapshot. Collection will be enabled only once a Datahike GC
coordinator can issue that snapshot/proof (with the same lease/minimum-age
discipline as primary Konserve GC). Until then, generations and orphaned
`.preparing-*` workspaces are retained conservatively and may be inspected or
removed only under external operator coordination.

`-sec-value` returns the full document, so a `:db.secondary/only` attribute
round-trips through `export-db`/`import-db`.

## Limitations (experimental)

- Cardinality-one document attributes; attribute-ident mode (not `:attribute-refs?`).
- Indexed path values must be konserve-lmdb-orderable scalars (string, keyword,
  symbol, long, double, boolean, uuid, instant) or sequences of them; a path
  landing on a map is skipped.
- `:db.secondary/only` means plain `[?e :doc/data ?v]` returns the **hash**, not
  the document — read documents through the index (`read-doc` / `doc-project` /
  `-sec-value`), which is the point of keeping them out of the primary.
- Consuming an upstream entity-filter is implemented, but this datahike build
  does not push one into an external engine's `-search` yet (it uses the produced
  bitmap to guide the primary scan instead). Forward-compatible.
- Valid-time (`:db.valid/*`) is not pushed down; datahike's generic post-filter
  applies if a query sets `:datahike/valid-at`.
- Touched transactions currently pay for a full LMDB compact-copy; this is a
  correctness baseline, not the target high-throughput write path.
