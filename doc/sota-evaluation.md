# Evaluating konserve-lmdb + boring as a document store

**Status: plan.** Written at the end of a long session so the next one starts
here rather than reconstructing. Numbers below were taken under load with the
governor on `powersave`; ratios are reliable, milliseconds are not.

---

## What we established, and what turned out to be wrong

**The index is not marginal.** Random access into a large array — the document
store access pattern — is 218× faster indexed, flat in document size, for +0.2%
space:

```
 elements     bytes |   scan us  index us   speedup
     1000     67906 |     55.40     25.64     0.95x
    10000    688906 |    246.94     16.72    28.59x
   100000   6988908 |   2423.08     13.99   218.65x
```

Index time is FLAT (25.6 → 16.7 → 14.0 µs) while scanning grows linearly.

**Arrays need no canonical ordering.** Position is the key, so the binary search
over anchors is always valid and none of canonical's ~2.6× encode cost applies.
Every adversarial case run against the index before this was on *maps*, which do
need sorting — and the array case could not be measured at all, because `get`
with an integer index on an array cursor returned nil (fixed, `816e64d`).

**For maps, the index needs canonical ordering** and then pays 3.6–95× above a
few thousand keys. An ordinary Clojure hash-map iterates in hash order, so its
keys do not ascend on the wire and the binary search never triggers.

**`:trust-index :trusted`** is required for any of this: validation walks the
whole container, which is the work the index exists to avoid.

**`:shapes` halves both size and whole-document decode** on repeated key sets,
stays navigable, and makes projection ~4× slower. It is mutually exclusive with
canonical (`:archival` refuses it).

---

## The four encodings, and what each is for

| encoding | size | navigable | whole-doc read | projection |
|---|---|---|---|---|
| stringref (CBOR default) | 0.74× | **no** | baseline | impossible |
| navigable (`:stringref false`) | 1.00× | yes | baseline | good |
| `+ :shapes` | **0.55×** | yes | **2.1× faster** | 4× slower |
| `:archival` (canonical) | 1.00× | yes | baseline | best on wide **maps** |

Plus `:index`, orthogonal: a large win on arrays, and on maps only when
canonical.

**This is a real fork and users should choose.** But we still have to pick
defaults, and the current ones were chosen before the array result existed.

---

## Plan

### 1. Fix `:index-min` — the criterion is wrong, not just the number

The default is 16, which cannot repay a frame entry. But entry count is the
wrong measure: 8000 `{:v j}` entries do not justify an index while 1000 nested
ones do. The distinguishing quantity is **how many sub-items a linear walk
would traverse**, which the writer knows at seal time.

Change the criterion to subtree item count; raise the effective threshold.

### 2. Real corpora, not synthetic ones

Every payload so far has been guessed, and the guesses hid the array case for a
whole session. Use:

- **OSM extract** (city-sized, `.osm` → EDN): a huge array of elements, each a
  small map with a nested `:tags` map. The shape the 218× result models.
- **DOM dump** (a real page → EDN): deep recursive nesting, small containers,
  high skip cost per element. The shape where per-element skip cost — the thing
  `expand-slot`'s docstring reasons about — actually dominates.
- **A public JSON corpus**, so numbers are comparable to published work.

### 3. The matrix, per corpus

Four encodings × {whole read, projection, range scan} × {indexed, not},
with **correctness asserted in the same run** and allocation measured
alongside time.

### 4. Competitors — see below on scoping

### 5. Publish the losing rows

The 1000-element row above says 0.95×. It goes in the README next to the 218×.

---

## Who we are actually competing with

**Not MongoDB.** That comparison is a category error and would measure the wrong
thing: MongoDB is a server, so any benchmark against it is dominated by the
process and network boundary and by driver-side BSON→object conversion, not by
storage or encoding. Cloning it (a multi-GB C++ tree with a long build) would
cost a lot and settle nothing.

Where MongoDB genuinely beats us is worth stating plainly anyway, because it is
the same gap whoever we compare against:

- **Secondary indexes on document content.** MongoDB answers
  `{tags.name: "X"}` from an index; we scan every blob and project. Our 14 µs
  projection makes the scan cheap, but it is still O(documents) against their
  O(log n).
- **A query planner** choosing among indexes, compound and covered queries.
- **Sharding and replication.**

Where an embedded library wins is equally structural: **no serialization
boundary at all.** MongoDB always materialises BSON and ships it to a driver;
we hand a cursor over the mmap. That is not a tuning difference.

**The bar to actually beat:**

| system | why it is the real comparison |
|---|---|
| **SQLite + JSONB** | embedded, ubiquitous, binary JSON with skip-scan field access. This is the honest bar for "embedded document store", far more than MongoDB. |
| **datalevin** | embedded, Clojure, LMDB-based. Direct competitor; already a bench dependency. |
| **BSON `RawBsonDocument`** (JVM) | the same lazy skip-scan technique boring.nav uses, in the archetypal document store. Beating it is the specific claim. |
| **simdjson On-Demand** | published reference point for lazy field access. Not JVM, so cite rather than run. |

**The defensible claim** is not "faster than nippy" (already true, and not
interesting) but: *schemaless lazy field access with an in-blob index, giving
O(log n) where BSON and simdjson On-Demand are O(n) — without a schema, which is
what FlatBuffers and Cap'n Proto need for their O(1).*

That is a real position. It is narrower than "best document store on the
planet", and it is one we can actually defend with measurements.

### The gap we should be honest about

We have **no secondary index on document content**. `scan` + `project` is a
fast collection scan, not an index lookup. For konserve-lmdb the ordered
keyspace covers key-based access, and datahike brings its own indexes — but a
user wanting `WHERE tags.name = 'X'` gets a scan.

`../stratum` is the columnar engine for the analytics side, so the answer there
is "use stratum", not "make the document store columnar".

---

## Process note

Three results in the session that produced this document were fiction: a Java
optimisation that was never recompiled (`target/classes` is prebuilt — run
`clojure -T:build javac`), a navigation benchmark timing a `nil` return, and
index verdicts taken on maps that were never sorted. Each came from measuring
before verifying.

**Every measurement from here asserts correctness in the same run.**
