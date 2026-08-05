# Format v2 — order-preserving keys, boring values

**Status: design, not implemented.** This is the plan for the one breaking
change konserve-lmdb should make before it is declared stable.

Two changes ride together because each alone would need a migration and the
migration is the expensive part:

1. **Keys become order-preserving**, so byte order matches natural order and
   range/prefix scans mean something.
2. **Values become boring (CBOR)**, dropping the private buffer format.

---

## Why now

Both are wire-format changes. The value format alone could have been migrated
lazily — a legacy blob always starts with `TAG_MAP` (`0x0C`) and CBOR never
does, so per-blob dispatch needed no migration at all. **Keys have no such
escape.** You cannot dispatch on a key you have not found yet, and an old
key and a new key are both just bytes. So changing the key encoding means
rewriting every entry, and that is the moment to also stop carrying two value
formats.

The window is now, while the backend is pre-stable and nobody's data depends
on the current bytes.

---

## What is wrong with v1 keys

`buffer/encode` writes `tag | length(4B big-endian) | content`. Length before
content, and integers in two's complement. Measured:

```
strings  natural:    [a aa aaa ab b z zz]
         byte order: [a b z aa ab zz aaa]     "z" < "aa": grouped by length

integers natural:    [-5 1 2 10 100]
         byte order: [1 2 10 100 -5]          negatives sort last
```

`"a"` is `05 00000001 61`. Ordering is by *(type, length, content)*, which is
stable and deterministic but is not the key's order. A prefix scan built on it
returns the wrong set, silently.

---

## v2 key encoding

One type tag, then a self-delimiting, order-preserving body. The tag sorts
first, so keys group by type; choose tag values so the type order is the one
you want to expose.

| type | encoding | why |
|---|---|---|
| nil / false / true | tag only | fixed order by tag |
| long | tag + 8B big-endian **with the sign bit flipped** (`XOR 0x8000…`) | `-5` becomes `7FFF…FB`, `1` becomes `8000…01`, so negatives sort first |
| double | tag + IEEE bits; if the sign bit is set flip **all** bits, else flip only the sign bit | negative floats otherwise sort in reverse among themselves |
| string / keyword / symbol | tag + UTF-8, `0x00` escaped as `0x00 0xFF`, terminated by `0x00` | self-delimiting **and** order-preserving |
| uuid | tag + 16 raw bytes | already ordered as unsigned |
| vector (tuple key) | tag + each element encoded as above, then `0x00` | composition is what makes multi-part keys work |

**No length prefix anywhere.** Byte comparison already orders prefixes
correctly — `[61] < [61 61] < [61 62] < [62]` gives `a < aa < ab < b` — so the
length field was the entire problem for strings.

**The escape is order-preserving**, which is the part worth checking rather
than assuming:

```
"a"    = 61 00              "a\0b" = 61 00 FF 62 00    ->  "a" < "a\0b"  ✓
"a\0"  = 61 00 FF 00        "ab"   = 61 62 00          ->  "a\0" < "ab"  ✓
```

This is FoundationDB's tuple-layer scheme. It is worth taking wholesale rather
than inventing: the failure mode of a subtly wrong escape is a range scan that
silently returns the wrong set.

---

## v2 values: boring only

The buffer format goes away for writing. It survives **only** as a decoder on
the migration path, and can be deleted entirely once no v1 stores remain.

The trade, measured, and stated plainly because it is not all upside:

| | boring | buffer |
|---|---|---|
| decode, 147 B object | 0.773 µs | **0.537 µs** (1.44× faster) |
| decode, reused Reader | 0.696 µs | — |
| decode, 8 KB node | **28 µs** | 74 µs (2.6× slower) |
| size, 5-key map | **82 B** | 106 B |
| size, `{:v 42}` | **11 B** | 20 B |
| size, 256-datom node | **~half** | — |

So boring costs ~1.3× on small-value decode — about 7% of a 2.2 µs store
round trip — and buys 23–45% less space, one format instead of two, and
handlers shared with every other konserve backend. Reusing the Reader recovers
only 0.077 µs of the gap, so the difference is inherent to CBOR being
self-describing, not something to tune away.

What it deletes: `buffer.clj` (1 041 lines) once v1 support ends, and
`datahike-lmdb` (535 lines, 306 of them handlers re-implementing Datom, Leaf,
Branch and PersistentSortedSet) immediately, because `datahike.cbor` and
`persistent-sorted-set.cbor` already provide those for boring.

---

## Detecting the version

A **reserved metadata key** whose bytes no key encoder can produce — a single
`0xFF` byte is not a valid v1 or v2 tag — holding `{:format-version 2}`
encoded with boring.

- Present and `2` → v2 store.
- Absent → v1 store.

One extra LMDB lookup at `connect-store`, never on the read path.

---

## Migration

**Copy to a new store, not in place.** This is a requirement, not caution: an
in-place migration leaves old-encoded and new-encoded keys in one database at
the same time, and they cannot be told apart — both are just bytes, and every
v2 tag is a valid v1 tag. There is no discriminator to resume from and no way
to know which half of a crashed migration you are looking at.

```clojure
(migrate-store! old-path new-path
                {:registry my-boring-registry     ; for v1 custom types
                 :type-handlers my-buf-handlers
                 :progress-fn (fn [n total] ...)
                 :batch-size 10000})
```

Shape:

1. Open the source read-only, in v1 mode.
2. Create the target and write its version marker **first**, so an interrupted
   run leaves an obviously-incomplete v2 store rather than an ambiguous one.
3. Stream entries in batches inside one write transaction each: decode the v1
   key, re-encode as v2; decode the v1 value with the buffer decoder,
   re-encode with boring.
4. Verify: entry counts match, and a sample of keys round-trips to the same
   value.
5. Leave the source untouched. The operator swaps and deletes when satisfied.

**Custom types need both registries** during migration — the buffer handlers
to read and a boring registry to write. That is the one place a user cannot
avoid supplying both, and the migration function should fail loudly with a
list of the type names it could not reconstruct rather than silently writing
`UnknownRecord`s.

---

## What `connect-store` does with a v1 store

**Warn, keep working, do not refuse.** Refusing on upgrade breaks a running
system for a property that is not a correctness problem; a store that works
today should keep working when the library is bumped.

```
WARN konserve-lmdb: store at /path uses format v1.
  Keys are not order-preserving, so range and prefix scans are unavailable,
  and values use the legacy buffer encoding.
  Migrate with (konserve-lmdb.migrate/migrate-store! "/path" "/new-path" opts).
  v1 support will be removed in a future release.
```

Once per store open, not per operation. A `:format` option can force `:v2`
(refuse a v1 store) for deployments that want the guarantee, and `:v1` to
silence the warning while a migration is scheduled.

Sorted-access functions must **refuse** on a v1 store rather than return
plausible wrong results — that is the whole reason for the change.

---

## Sorted access needs an API, not just an encoding

konserve's protocols have no range or prefix query — `PEDNKeyValueStore` is
`-get`, `-assoc`, `-dissoc`, `-keys`. So ordered access has to come through
konserve-lmdb's own surface, alongside the existing Direct API.

Design the API and the encoding **together**: which orderings the API promises
is what determines how much of the tuple encoding has to be exact. A
`scan-range` over string keys needs less than a `reduce` over mixed-type tuple
keys.

Sketch, to be settled before the encoding is fixed:

```clojure
(scan store {:from k1 :to k2})        ; ordered seq of [k v]
(scan-keys store {:prefix [:user]})   ; keys only, no value decode
(reduce-range store f init {:from k1 :to k2})
```

`scan-keys` is the one that pays for the encoding twice over: it needs no
value decode at all, so a prefix scan over a million entries touches only key
bytes.

---

## Order of work

1. **Agree the sorted-access API surface** — it constrains the encoding.
2. **Implement v2 key encoding** with property tests: for random key sets of
   each type, byte order must equal natural order, and encode/decode must
   round-trip. This is where a subtle escape bug hides.
3. **Switch values to boring**, dropping byte-0 dispatch (v2 stores are boring
   by definition).
4. **Version marker and the load-time warning.**
5. **`migrate-store!` and its verification pass.**
6. **Sorted-access functions**, refusing on v1.

Steps 2 and 3 are independent and can land in either order; everything else
depends on both.

---

## Values under 100 bytes

Worth recording, because it is where the design does *not* help: konserve's
metadata wrapper costs **65 bytes** with boring (`{:v 42}` is 11 B alone, 76 B
wrapped) and 84 B with the buffer format. For an 11-byte value the wrapper is
six times the payload, and no codec choice changes that.

Sub-100-byte values belong in the **Direct API**, which stores them without
the `{:meta ... :value ...}` wrapper. The codec is not the lever there; the
wrapper is, and shrinking it is a konserve conversation rather than a
konserve-lmdb one.
