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

---

## Correction: the secondary-index gap is a composition, not a hole

The section above lists "no secondary index on document content" as a gap.
That is wrong as stated. **datahike has secondary indices**, so the architecture
is index-then-fetch, as in any database:

- **datahike indices** narrow millions of documents to thousands, on the fields
  actually filtered on
- **konserve-lmdb + `project`** handles the remainder without materialising
  anything

What is unusual is the FETCH CONSTANT: 14 µs to pull a field out of a 7 MB
document, flat in document size. That is what makes "scan the non-indexed
remainder" viable at a scale where it normally is not.

Indexing everything — datahike's unstructured mode — is the wrong answer for a
DOM tree or an OSM extract, where most content is never queried. The hybrid
(index the few fields you filter on, keep the rest opaque but cheaply
projectable) is what Postgres JSONB users already do by hand.

### The claim, scoped honestly

> **We make "I did not index that field" affordable.** For indexed fields
> everyone is O(log n). For non-indexed fields, Postgres and MongoDB must
> materialise the document; projection reads it out of the mmap without
> building it.

At 1M documents a full projection scan is still ~14 s, so this is a claim about
NARROWING — index down to thousands, then project cheaply — not about replacing
indexes.

### The benchmark should be the composite query

Not the encoding micro-benchmark:

> Find documents where `indexed_field = v` (thousands of hits out of millions),
> then extract `deep.unindexed.path` from each.

Three systems, same corpus, results cross-checked between them:

| system | index | fetch |
|---|---|---|
| datahike + konserve-lmdb | datahike secondary index | `project`, zero-copy |
| **Postgres JSONB** | GIN / expression index | `jsonb_path_query` |
| MongoDB | index on the field | server-side, `explain(executionStats)` |

**Postgres JSONB first.** It is the closest architecture — indexed paths plus an
opaque document — `../pg-datahike` already targets it, and it is trivial to run.
Its known weakness is exactly what projection avoids: a non-indexed path
detoasts and parses the whole value per row.

For MongoDB, run a binary or container and read `explain("executionStats")`;
that isolates storage and query from transport, which is both more rigorous
than subtracting round-trip time and generous to them. An earlier draft of this
document said cloning it was not worth it — that is true of building from
source and irrelevant to running it.

### The semantics angle, which may matter more than speed

Versioned mode gives a **pinned read**: a consistent snapshot over an ordered
keyspace without holding a transaction open. Neither Postgres nor MongoDB
offers a stable map-reduce window of that shape. That is not a performance
claim and should not be benchmarked as one, but it is a genuine difference.

### A commercial angle: boring-backed JSONB in pg-datahike

`../pg-datahike` mimics Postgres JSONB. It could instead store boring blobs and
project out of them, which would put this fetch path in front of Postgres users
directly.

**Do not assume the win.** Postgres JSONB is more navigable than a naive reading
suggests: its on-disk form carries a per-key offset header, so a path lookup
inside an object is closer to a binary search than to a full parse. The
plausible advantages are narrower and need measuring rather than asserting:

- **TOAST.** A large JSONB value is chunked and must be detoasted before a path
  is walked. Whether boring bytes in a `bytea` avoid enough of that to matter is
  an open question — `bytea` toasts too.
- **Arrays.** JSONB's offset header helps object keys; deep positional access
  into a large array is where boring measured 218×.
- **No conversion at the boundary.** A JSONB path result becomes a Postgres
  datum and then a JDBC object; boring hands back a Clojure value from the
  mapping.

So the honest framing is "a candidate advantage on large arrays and at the
conversion boundary", not "wipe the floor". The composite-query benchmark
settles it either way, and Postgres is already installed on the dev machine.

### What to read in Postgres before benchmarking against it

Study the source before measuring, because the answer may already be there and
it changes what the benchmark is testing.

The specific question: **does JSONB already do what boring's index does?**

Recollection to VERIFY, not to trust — JSONB stores a `JEntry` array where most
entries carry a LENGTH and every Nth entry carries an absolute OFFSET
(`JB_OFFSET_STRIDE`, believed 32). That is the same stride-and-anchor scheme as
boring's index nodes. If true, Postgres has had this since 9.4, unconditionally
and without an opt-in, and our advantage is NOT "we have an index and they do
not".

Files to look at:

- `src/include/utils/jsonb.h` — `JEntry`, `JB_OFFSET_STRIDE`, container layout
- `src/backend/utils/adt/jsonb_util.c` — `findJsonbValueFromContainer`: is
  object key lookup a binary search over sorted keys? (JSONB sorts object keys
  on input, which is exactly the canonical ordering we had to add.)
- TOAST behaviour on path extraction: does a `jsonb_path_query` detoast the
  whole datum, or can it slice? This is the strongest remaining candidate for a
  real difference on large documents.

If JSONB turns out to be stride-indexed and key-sorted, then the honest
remaining advantages are: **deep positional access into large arrays**, **no
datum-to-JDBC conversion**, and **whatever TOAST costs that boring in `bytea`
avoids**. That is a narrower and more defensible claim, and it is the one worth
measuring.

Note the convergence either way: two independent designs arriving at
sorted keys plus strided offsets is evidence the design is right, not evidence
that one of them is redundant.
