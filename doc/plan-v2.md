# v2 implementation plan

Companion to [format-v2.md](format-v2.md), which fixes the *encoding*. This
fixes the *sequencing*, and settles the one design question format-v2.md left
open: how overwrite-in-place and append-with-versions coexist.

---

## The key layout decision

Both modes use **one key layout**. This is the load-bearing choice of the whole
plan, so it goes first.

```
mode A (overwrite in place)   0x60  enc(K)  0x00
mode B (append versions)      0x60  enc(K)  0x20 <8B seq>  0x00
                              ^tuple        ^optional version slot  ^terminator
```

**The version slot is a store sequence, not a clock.** A strictly-increasing
counter allocated inside the LMDB write transaction (a reserved counter key
bumped under the single writer). Wall-clock milliseconds cannot be used, for
two independent reasons that are both data loss rather than degradation:

- **Same-millisecond collision.** The timestamp is *part of the key*, so two
  writes to `K` in one millisecond produce the identical LMDB key and the
  second silently overwrites the first. At ≥2 writes/ms/key, append-only
  simply stops holding. Worse for `dissoc` then `assoc` in one ms — value and
  tombstone collide and which survives depends on order.
- **Clock retreat and cross-process skew.** LMDB stores are opened by multiple
  processes. Two processes stamping from their own clocks can write `K@1000`
  then, 5 ms later, `K@990` — which sorts *earlier*, so `-get` returns the
  stale value forever. Silent lost update, no GC involved. NTP step-back or VM
  resume does the same single-process.

Note konserve's `monotonic-now-ms` (`utils.cljc:22-44`) does **not** rescue
this: it is deliberately non-strict (`max(prev, wall)`), and its docstring
justifies that by same-millisecond ties being fail-safe — true where a tie is a
retention decision, false here where a tie is a key collision.

Wall-clock time still belongs in the record, as a **non-ordering field in the
value/meta**, so `keep-newer-than-T` and "as of wall time" remain expressible.
It just cannot be what sorts.

### The tag invariant that makes grouping work

Everything downstream — GC as a single scan, `-keys` dedupe, seek-then-step-back
— rests on *versions of one key being contiguous*, i.e. no other user key's
encoding may sort between two versions of `K`. That holds **only under an
invariant format-v2.md never states**:

> **No value encoding may begin with a byte ≤ `0x20`.** `0x00` is reserved as
> the tuple/string terminator, `0x20` as the version-slot tag. All type tags
> live in `0x21…`.

Verified by fuzzing 1501 random keys: **0 broken key groups** with all tags
≥ `0x21`, **46 broken groups** once one tag is `0x00`.

This matters because format-v2.md says the scheme is "worth taking wholesale"
from FoundationDB — and **FDB's null tag is `0x00`**. Taken wholesale, the
design breaks. Minimal counterexample with `nil` = `0x00`: `["a" nil]` sorts
*between* `["a"]`'s unversioned entry and `["a"]`'s versions. (FDB itself
patches this with a special escape for null inside nested tuples — a wart the
"wholesale" sentence hides.)

Two existing choices turn out to be load-bearing for grouping, not just for
self-delimitation, and should be commented as such so nobody "simplifies" them:

- **The string terminator.** `"a"` vs `"a b"`: the space is `0x20`. Grouping
  survives only because the terminator sits where `"a b"` has its `0x20`. Drop
  it and `"a b"`'s key lands strictly inside `"a"`'s version range.
- **The escape byte being `0xFF`.** `enc("a")` is a proper prefix of
  `enc("a\0")`; safe only because `0xFF > 0x20`. A `0x00 0x01` escape — a
  common alternative — would break grouping.

**Also: string, keyword and symbol need three distinct tags.** format-v2.md
puts them in one table row. Sharing a tag makes `(assoc store :a v)` and
`(assoc store "a" v2)` produce identical LMDB keys — silent data loss — and
leaves `decode-key` unable to recover the type. Decide how `:ns/name` renders
while assigning them.

The version slot is *absent* in mode A. Because the tuple terminator `0x00`
sorts below the long tag `0x20`, an unversioned entry sorts **before** every
versioned entry of the same key. That single fact buys three things:

- **Mode A costs 2 bytes**, not 9. No timestamp is stored.
- **Mode A keeps plain `mdb_get`.** The key is fully determined by `K`, so
  there is no seek, no cursor, no branch on the read path. Mode A performance
  is what it is today plus 2 bytes of key.
- **A → B needs no migration.** Existing unversioned entries simply read as
  the oldest version of their key. Flipping a store to versioned mode is a
  marker change, not a rewrite.

The alternative — bare keys in A, tuples in B — makes mode B a second breaking
change with a second migration. Not worth 2 bytes.

**Rejected:** mode A storing a constant `ts=0` instead of omitting the slot.
Same ordering behaviour but 9 bytes instead of 2, for no gain.

---

## Phases

Each phase is independently shippable. 0–4 deliver the ordered keyspace in
mode A only; 5 adds versioning on top and needs nothing from mode A that
mode A does not already need for itself.

**Status:** 0 ✅ · 1 ✅ · 2 ✅ · 3 ✅ · 4 ✅ · 5 ✅ — 101 tests, 615 assertions.
All phases are on `boring-support`. The ordered keyspace is live for new
stores, existing stores keep working as v1 with a warning, `migrate-store!`
upgrades them, and `scan`/`scan-keys` (plus reverse, full interval coverage and
key pushdown) refuse on v1. Mode B is wired through the konserve protocols with
tombstones, pins and a converging GC.

The freelist constraint under Risks is resolved: scans are chunked into short
read transactions, so they cannot pin the freelist.

Two things stated in the plan remain deliberately unbuilt, both noted in the
source rather than forgotten: a **cross-process pin registry** (the current one
is in-process, so multi-process deployments must not run GC unattended) and
**value-level pushdown** via `boring.nav` projection, which is the real answer
to filtering on value content without decoding.

### Phase 0 — cursor primitives
`native.clj`. Add op constants `MDB_SET_KEY` 16, `MDB_SET_RANGE` 17,
`MDB_PREV` 12, `MDB_LAST` 6, `MDB_GET_CURRENT` 4; bind `mdb_cursor_put` and
`mdb_cursor_del`. All five values verified against the real `MDB_cursor_op`
enum in `lmdb.h:398-427`.

`with-cursor` should mirror `with-write-txn` (`native.clj:485`), **not**
`with-read-txn` (`native.clj:325-338`) — the latter does not wrap `with-env-op`,
so mirroring it verbatim inherits the env-close/SIGSEGV gap that machinery
exists to prevent.

`lmdb-keys` (`native.clj:670-695`) proves cursors work but is **not** a template
for seek-based scans, for three reasons that each need fixing in a range API:
it eagerly copies every key into one vector (no laziness, no early stop); it
allocates holders and `MDB_val`s from the env's **shared, never-freed arena**
(`native.clj:676,680,683-684`), which is fine for occasional enumeration and
a leak under per-query scanning; and it exits on any non-zero rc without
distinguishing `MDB_NOTFOUND` from a real error (`native.clj:688-691`),
silently truncating results.

### Phase 1 — v2 key encoding
Replace the bodies of `encode-key`/`decode-key` (`store.clj:25,30`).

The funnel is complete **inside `store.clj`** — all 16 encode sites and the
single decode site (`store.clj:286`, in `-keys`) route through them, no test
constructs key bytes, and there is no persisted fixture or on-disk store in the
repo, so this is a safe swap for stored data. Two caveats:

- `bench/konserve_lmdb/run_benchmark.clj:70,81,85,96` builds store-shaped keys
  with `buf/encode` against a raw env, bypassing `encode-key`. Harmless to data
  (separate env) but it stops measuring the real key cost after this phase.
  Update it or it silently benchmarks the old encoding forever.
- `-multi-dissoc` (`store.clj:272-277`) re-indexes results by **byte-array
  identity**, depending on `encode-key` returning the same array object. Any
  caching or copying in the new encoder breaks it. Undocumented today; document
  or remove the dependency.

Property tests are the deliverable, not the encoder. Three properties, and the
first is stated wrong in the obvious formulation:

1. **Byte order equals *codepoint* order** — not "natural order". UTF-8 byte
   order is codepoint order; Clojure's `compare` on strings is
   `String.compareTo`, which is **UTF-16 code-unit** order. They disagree on
   supplementary characters: `U+10000` (`f0 90 80 80`) sorts *after* `U+E000`
   (`ee 80 80`) by bytes but *before* it by `compareTo`. So either state the
   property as codepoint order and test with a codepoint comparator, or accept
   UTF-16 order and encode via CESU-8/WTF-8. Pick deliberately.
   The scratchpad prototype does **not** catch this — it generates
   `(char (rand-int 300))`, BMP-only. Generating BMP-only test data is exactly
   how this ships broken.
2. **Encode/decode round-trips**, including embedded NUL. Confirmed exhaustively
   over all 156 strings of length ≤ 3 from `{U+0000, U+0001, U+00FF, a, b}`:
   0 round-trip failures, 0 self-delimiting failures. The escape is sound —
   `0xFF` never occurs in valid UTF-8, so it is unreachable by accident.
3. **Group contiguity** — no key's encoding sorts between two versions of
   another key. This is the invariant above, and it is the one that silently
   corrupts range scans rather than failing loudly.

### Phase 2 — boring values only
v2 stores are boring by definition, so the byte-0 dispatch (`legacy-map-tag`)
disappears from the v2 **konserve-protocol** path — four call sites, not one:
`store-decode` (`store.clj:89-105`), `store-decode-meta` (`store.clj:121-124`),
`make-buf-decode-fn` (`store.clj:141`), and `-get-in`'s Direct-API guard
(`store.clj:171`).

Two live write-side users of `buffer.clj` have to go first. Both are resolved
decisions, not open questions:

**Remove `:legacy-encoding?`.** It is a write-side store option
(`store.clj:83-86`, `connect-store` at `store.clj:394`) with test coverage
(`store_test.clj:177,294`), but it was added in `621f9d4` and that commit is in
**no tag** — the latest release, `0.1.17`, predates it. So this is a deletion,
not a deprecation. Reading v1 blobs is unaffected: byte-0 dispatch stays until
migration ends. What goes is the ability to *write* the legacy format.

**The Direct API stops enforcing an encoding: bytes in, bytes out.** Today
`put`/`get`/`multi-put`/`multi-get` (`store.clj:471,463,503,489`) hardcode the
buffer format — they do honour a user registry via `:type-handlers`
(`buf/encode-with-registry`), but only within that one format. The Direct API
exists for people who want raw speed and are not using konserve, and picking
their codec for them is the opposite of that. It should take and return
`^bytes` and let the caller encode however they like — boring, nippy, protobuf,
raw. That also lets a caller write straight through boring's `write-indexed!`
without a round trip through our encoder.

The split this establishes is worth stating as a rule:

> **The store owns key encoding, because it owns ordering. The user owns value
> encoding, because they own semantics.**

So keys stay structured under the v2 encoding even in the Direct API; only
values become opaque. This is a breaking change to the Direct API signature and
belongs in the same release as the rest of v2.

With both done, `buffer.clj` really is migration-only, and can be deleted once
no v1 stores remain.

Independent of phase 1; either order. But phase 2 cannot gut `buffer.clj`
before phase 1 lands, since `encode-key` still calls `buf/encode`
(`store.clj:28`).

### Phase 3 — version marker + load-time warning
Reserved `0xFF` key holding `{:format-version 2 :versioned? false}`. One lookup
at `connect-store`, never on the read path.

**`-keys` must be taught to skip it.** `store.clj:286` calls `decode-key` on
every raw LMDB key with no guard, so the marker would be fed to the key decoder.
There is precedent for exactly this filtering — `-keys` already excludes UUID
keys typed `:append-log` (`store.clj:295-298`) — and that same hook is where
mode B's tombstone filtering goes. Warn-don't-refuse on v1, per
format-v2.md. Sorted-access functions **refuse** on v1 rather than return
plausible wrong results.

### Phase 4 — `migrate-store!` + sorted access API
Copy-to-new-store (in-place is impossible — every v2 tag is a valid v1 tag, so
a crashed migration is unrecoverable). Then `scan` / `scan-keys` /
`reduce-range`, and range specs over `:from`/`:to`/`:prefix`.

### Phase 5 — versioned mode (opt-in)
Everything below.

---

## Mode B: what versioning actually requires

Opt-in at store creation, recorded in the marker. Four additions:

**1. Point read becomes seek-then-step-back.** `MDB_SET_RANGE`, then `MDB_PREV`.
Three details, all verified against real liblmdb through the C API, and all
three are silent-wrong-answer bugs rather than errors:

- **The upper bound is `0x60 ‖ enc(K) ‖ 0x21`**, the version-slot tag plus one.
  The naive reading of "`[K, +∞]`" as `seq = Long/MAX_VALUE` collides with a
  real version at that seq and `MDB_PREV` then returns the *second*-newest.
- **A pinned read must seek `[K, pin] ‖ 0x01`.** `MDB_SET_RANGE` lands *on* an
  exact match, so `MDB_PREV` from `[K, pin]` returns the version strictly
  *older* than `pin` — implementing `newest < P` while the GC rule implements
  `newest ≤ W`. Left unfixed, GC keeps precisely the version the read does not
  use and deletes precisely the one it does. Appending `0x01` (one above the
  terminator) avoids this without a `pin+1` overflow at `Long/MAX_VALUE`.
- **The landed key must be validated against `K`'s group.** For a key with no
  entries, `SET_RANGE` + `PREV` lands on *the previous user key's newest
  version* and returns it as `K`'s value — no error, no nil. Check the prefix
  `0x60 ‖ enc(K)` and that the next byte is `0x00` (mode A) or `0x20` (a
  version). That check is exact only under the tag invariant above; leave the
  invariant broken and the check can be fooled too.

Edge cases that behave but need code: `K` before every key → `PREV` gives
`MDB_NOTFOUND`, treat as a miss. `K` after every key → `SET_RANGE` gives
`MDB_NOTFOUND` but `PREV` still returns the last entry. That is real LMDB
behaviour and is **not documented in `lmdb.h`** — use `MDB_LAST` explicitly
rather than depending on it.

Cost still unmeasured — needs phase 0, and it is the one number that could
change the mode-B calculus.

**2. `-dissoc` writes a tombstone, not a delete.** Otherwise a pin taken before
the delete would see a value that no longer exists. A tombstone is a version
whose value is a reserved marker.

**3. `-keys` dedupes.** Take each user key's **newest version; if that version
is a tombstone, omit the key entirely.** Not "newest non-tombstone version" —
that skips backward past the tombstone and reports deleted keys, and then stops
reporting them once GC collapses the group, making GC observably change `-keys`
output. Versions are adjacent, so this is a scan that skips to the next key
prefix — cheap precisely because of the key layout.

This is the broadest change in mode B, because **one-user-key-equals-one-LMDB-
entry is assumed in four places**: `-keys` maps every raw entry to one returned
key with no dedupe (`store.clj:283-299`); `-multi-dissoc` assumes one delete
result per key (`store.clj:269-277`); `-dissoc`/`-exists?` are single-entry
`lmdb-del`/`mdb_get` (`store.clj:233,155`); and `store_test.clj:76` asserts
`(= 3 (count ks))` after three assocs. Each needs revisiting. Nothing in the
repo has a conflicting timestamp/version/GC concept to collide with — there is
no gc namespace, and `mdb_env_stat`/`mdb_stat` are not bound, so there is no
entry-count reporting to correct.

**4. GC.**

---

## GC

**Pins are sequence numbers**, not timestamps — same reasoning as the version
slot. A pinned read seeks `[K, pin] ‖ 0x01` and steps back.

**The collection rule.** Let `W` = the minimum live pin. For each key, the
version visible to a pin `P` is the newest version `≤ P`. Since every live pin
is `≥ W`, no live pin can see a version older than *the newest version `≤ W`*.
So:

> Delete every version strictly older than the newest version `≤ W`. Keep that
> one and everything after it.

The rule is sound — the proof is two lines — but it needs four preconditions,
and the obvious implementation violates all four. They are the actual work:

**(i) The anchor may not exist.** With versions at 10/20/30 and `W`=5 there is
no version `≤ W`. The correct reading is vacuous: **delete nothing for this
key.** The tempting fallback — "keep at least the newest" — deletes 10 and 20,
so a pin at 5 that correctly returned *absent* now returns `v@30`. A phantom
read, not a stale one, which is why it will not look like a GC bug when it
surfaces. State it explicitly.

**(ii) `W` must bound every pin live at any point during the sweep.** Pin
acquisition is two steps — read the counter, then register — and a pin in that
window is invisible. With `K` at 30 and 110: reader reads seq 100, writer
appends `K@110`, GC finds an empty registry, takes `W = +∞`, anchors at 110 and
deletes `K@30`; the reader then registers pin 100 and finds nothing. No clock
skew or batching needed. **Allocate the pin's sequence inside the same critical
section that registers it**, and take `W = min(current, live pins)` — never an
unbounded `+∞`. This is exactly what datahike's collector does, capturing the
cutoff before reading the guard and min-ing the two (`gc.cljc:239-243`).

**(iii) The read must implement `newest ≤ P`**, matching the rule. See the
`‖ 0x01` seek fix above — the naive seek implements `newest < P`, and the
mismatch means GC deletes exactly the version the read wants.

**(iv) Nothing may be inserted below the anchor mid-sweep.** Batching is safe
with respect to `W` itself (a rising `W` only collects more; an aborted batch
leaves a valid prefix-deletion). The hazard is that a group's *verdict* is read
in batch `n` and executed in batch `n+1`, with the single writer running in
between: GC sees `[v@10, tombstone@20]`, decides "delete group", the writer
commits `K@25`, and batch `n+1` destroys a committed write. **Re-read the
group's newest version inside the deleting transaction and abort if it moved.**
Also, write-txn cursors do not survive commit, so each batch must re-seek by
last key.

**The mode-A entry is version `−∞`, and the group-delete must include it.**
If the newest version is a tombstone older than `W`, the whole key group goes —
but a group-delete scoped to the version prefix `0x60 ‖ enc(K) ‖ 0x20` leaves
`0x60 ‖ enc(K) ‖ 0x00` behind, and `-get` then steps back onto it: **the deleted
key returns, holding its pre-migration value.** It also leaks forever, since no
rule anchors it. Every store that flipped A→B is full of these, precisely
because that flip is advertised as needing no migration. Range the group-delete
and the anchor computation over `0x60 ‖ enc(K) ‖ 0x00` … `0x60 ‖ enc(K) ‖ 0x21`.

**`mdb_cursor_del` leaves the cursor positioned such that a following
`MDB_NEXT` can skip an entry.** A delete-then-step sweep leaves every other
stale version behind, so GC never converges — each pass halves the garbage. Use
`MDB_GET_CURRENT` to establish position after each delete. This is why phase 0
binds it.

**Why this is tractable here specifically.** Versions of one key are
contiguous, so GC is a **single sequential cursor scan** — walk the store once,
handle each key group as it appears, no random access, no reachability graph.
That is much simpler than datahike's `gc-storage!`, which has to mark over a
commit DAG. The ordered key layout is what makes it a scan instead of a graph
traversal.

**Where the correctness actually lives: the pin registry.** The sweep is easy;
tracking `W` is not. Two structural problems, and an earlier draft of this doc
cited both datahike's `gc-guard` and LMDB's reader table as the model to copy
without noticing they are **incompatible answers to the first one**:

**Scope.** `gc-guard` is an in-process atom (`defonce in-flight`), explicitly
scoped to "all writers run in one JVM," warning when that is violated
(`gc.cljc:245-248`). LMDB's reader table is a shared mmap'd lock file,
cross-process by construction. LMDB stores *are* opened by multiple processes,
so an in-process registry means one process's GC cannot see another's pins and
deletes under its live readers. Pick one: the reader-table model, or in-process
plus refusing to open a mode-B store multi-process.

**Crash polarity, which is inverted relative to `gc-guard` in both directions.**
`gc-guard` is fail-safe by construction — a dead process's entry vanishes *and*
what it wrote becomes unreachable garbage, so need and protection disappear
together. A pin protects a reader that is *somewhere else*, which decouples
them, and both ends break:

- Registry in memory → pin lost on restart, `W` jumps, **GC deletes under a
  live reader.**
- Registry persisted → holder crashes, entry is permanent, **`W` stalls
  forever.** Every version written since is retained, and LMDB never returns
  space, so one leaked pin is a permanent disk commitment recoverable only by
  dump-and-reload. An exception on a non-`finally` path is enough.

Three fixes, cheapest first: **(a)** a `with-pin` macro releasing in `finally`
— free, mirrors `with-unreferenced-writes`, does not survive a crash;
**(b)** `:max-pin-age` after which GC ignores the pin — needs a validity
generation checked by every pinned read so an expired pin **fails loudly**
rather than silently returning post-GC state, and that second half is the part
usually omitted; **(c)** a full reader table, the only one covering crash *and*
multi-process. Do not put pins in LMDB data — acquiring a pin would become a
write transaction, serializing readers behind the single writer.

Budget the effort here, not in the sweep.

**Retention policies** layer on top of the safety rule, never under it:
keep-last-N, keep-newer-than-T. The safety rule always wins.

---

## Risks

**LMDB never returns space to the OS.** Version growth sets a permanent
high-water mark. This is the strongest argument for GC being part of phase 5
rather than a follow-up — append-only without collection creates stores that
cannot be shrunk.

**The range API can defeat GC entirely.** LMDB reuses freed pages only once no
read transaction older than the freeing transaction remains. A `scan` or
`reduce-range` holding one long read txn — the *natural* shape for phase 4's
API — pins the freelist, so GC's freed pages are never reused and the map keeps
growing. That is precisely the failure GC exists to prevent, and it is a
sharper hazard than the high-water mark above. Pinned reads and range scans must
use **short read transactions re-opened per chunk**; pins are sequence numbers
rather than txns, which is exactly what makes that correct. This constrains
phase 4's API design, so it needs deciding before phase 4, not during phase 5.

**GC blocks the single writer.** A full-store sweep occupies the one write slot,
hence the batching in (iv).

**Mode B point-read cost is unmeasured.** Seek+step-back vs `mdb_get`. Expected
small, but it gates whether mode B is viable as a default for anything.

**Protocol semantics.** Both modes satisfy `PEDNKeyValueStore` — it is a
mutable-document interface and "newest version wins" implements it faithfully.
But `-dissoc` meaning "tombstone" is observably different under GC pressure,
and that belongs in the docs.

---

## What this does not cover

Datahike-on-konserve-lmdb, and the secondary-index/RoaringBitmap projection
work. Those consume the range API from phase 4; they do not constrain it enough
to design against yet.
