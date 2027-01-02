# Notes: a high-level Rust API

Status: **notes for discussion, 2027-01-02. Nothing here is implemented, and
the sketches have not been compiled.** The owner of this fork reviews the
design before any code is written.

## What is decided, and what is not

Decided:

* A typed API, built directly on the `rlmdb` crate. It does not go through
  the C API.
* It is modelled on [`heed`](https://docs.rs/heed), so that moving from heed
  is easy. It does not have to match heed exactly. This replaces the older
  goal in `DESIGN.md` ("Mirror `heed` 0.23.1"), where heed code should
  compile with only an import change.
* BLAST (the Rust port, blast-rs) is the first user to design for.
* Speed may come from a cleaner API. No caches, tuning knobs or extra layers
  for speed alone.
* The starting point is the full list of LMDB features. Each one gets a typed
  form or a written reason why not.

Everything else below is a proposal. The open questions are at the end.

## What the API must make easy

From reading programs that use LMDB (blast-rs, heed, meilisearch, arroy,
monero, nostr-lmdb and strfry):

| Need | Who | Typed form |
|---|---|---|
| Look up one key | all | `db.get(&txn, key)` |
| All values of one key | blast, monero | `db.values(&txn, key)` on a duplicate database |
| Load sorted data in bulk | blast, monero | `db.appender(&mut txn)` |
| Scan a range or a prefix | meilisearch, arroy, strfry | `db.range(..)`, `db.prefix(..)` |
| Read only the keys | blast, meilisearch | `db.keys(&txn)` |
| Delete while scanning | meilisearch, arroy | a write cursor, without `unsafe` |
| Find a value by how it starts | monero | `db.values_from(&txn, key, from)` |
| Resume a scan at (key, value) | strfry | the same call |
| Own encodings and orders | meilisearch, monero, strfry | codec and order traits |
| Read transaction that owns its environment | meilisearch | needs work in the core, see below |
| Grow the map | blast, monero | see "Growing the map" |

## Main types

```rust
Env                       // cheap to clone (an Arc)
EnvOptions                // map size, max dbs, flags, format 0.9 or 1.0
RoTxn<'env>, RwTxn<'env>  // the core's types, or thin wrappers
Table<K, V>               // one value per key
MultiTable<K, V>          // sorted duplicates: many values per key
```

The names `Table` and `MultiTable` are placeholders. `Database<K, V>` and
`DupDatabase<K, V>` would be closer to heed.

### Two database types instead of one

heed has one `Database` type for both kinds of database. I suggest two,
because the two kinds answer different questions:

* `get` on a duplicate database silently returns only the first value. With
  its own type, the call is named `first_value`, and `values` returns all.
* `delete(key)` removes every value of the key there. Its own type can have
  `delete_key` and `delete_value`.
* Flags such as `APPEND_DUP` or `NO_DUP_DATA` mean nothing on a plain
  database. They become methods that exist only where they make sense.

The cost is one more type to learn, and some edits when moving from heed.

### Reads work in both kinds of transaction

Read methods take any `T: Transaction`. That trait already exists in the
core, and both `RoTxn` and `RwTxn` implement it. heed needs a `Deref` from
write to read transaction for this.

Borrowing then does the safety work, as in the core today. A value read from
a write transaction borrows it, so it cannot be kept across a `put`.

## Encoding keys and values

```rust
trait Encode<'a> { type Item: ?Sized + 'a; fn encode(item: &Self::Item) -> Result<Cow<[u8]>>; }
trait Decode<'a> { type Item: 'a;          fn decode(bytes: &'a [u8]) -> Result<Self::Item>; }
```

This is heed's shape. Basic codecs: `Bytes`, `Str`, `Unit`, integers with a
stated byte order, `Ignore` (skip decoding) and `Lazy` (decode on demand).
Serde codecs are behind cargo features.

Points to get right:

1. **Values in the map are not aligned.** LMDB only promises 2 bytes. A codec
   must never hand out `&u32` or `&[u64]`. Integers are copied out.
   References to `[u8; N]` or to unaligned types are fine.
2. **Fixed-size items should not allocate.** An integer encodes into an array
   on the stack. `Cow<[u8]>` cannot express that without borrowing from the
   item. An associated buffer type (`type Buf: AsRef<[u8]>`) can.
3. **Encoding can fail** (too long a key, a NUL byte), and so can decoding.
   The error says which of the two failed, and for which database.

### The order of keys belongs to the codec

LMDB sorts keys as bytes unless told otherwise. This is easy to get wrong:

* Little-endian integers do not sort by number. Key 256 comes before key 1.
* `INTEGER_KEY` sorts by number, but needs native byte order and a size of 4
  or 8 bytes. It compares unsigned, so negative numbers come last.
* The duplicate flags have the same problem for values.

Blast has such a case. Its `taxid2offset` table has little-endian keys in a
byte-sorted database. Looking up one tax ID works. A numeric range would
return wrong results without any error.

So the proposal is that a key codec states two things:

* The database flags it needs (`INTEGER_KEY`, `REVERSE_KEY`, none), or its
  comparison function. Opening a database whose stored flags differ is an
  error. The core stores the flags in the file, so this can be checked.
* Whether its stored order is the order of the Rust type. Only then does
  `range(a..b)` exist (a marker trait, for example `OrderedKey`). Lookups and
  full scans work for every codec.

A custom comparison function is **not** recorded in the file. Opening with
the wrong one cannot be detected, and it damages the tree on the next write.
The documentation must say so. In the core a comparison function is a plain
`fn` pointer, so a trait with a static method maps to it directly.

## Reading

```rust
let txn = env.read()?;
let name: Option<&str> = users.get(&txn, &42)?;

for item in users.range(&txn, 10..20)? { let (k, v) = item?; }
for oid in acc2oid.values(&txn, "P12345")? { let oid = oid?; }
```

* Iterators are ordinary Rust iterators, and can also run backwards. Items
  borrow the transaction, not the iterator, so they can be collected.
* In the core, stepping a cursor is the fastest path we have: about 0.7 times
  the time of C on Linux x86-64. Decoding must be inlined, and the iterator
  must not look anything up again per step.
* `values` on a database with fixed-size values can read a page at a time
  (`GET_MULTIPLE`). It can hand out `&[[u8; N]]` chunks with no `unsafe`.
  Whether this is worth it for ordinary iteration has to be measured.
* `count` of a key's values is available without reading them.

A `reader` object that holds one cursor for many lookups is worth having. It
avoids opening a cursor per key, which blast does well today by hand:

```rust
let mut r = acc2oid.reader(&txn)?;
for acc in accessions { for oid in r.values(acc)? { .. } }
```

## Writing

```rust
let mut txn = env.write()?;
users.put(&mut txn, &42, "alice")?;          // insert or replace
users.insert_new(&mut txn, &42, "bob")?;     // false if the key exists
txn.commit()?;                               // dropping it aborts
```

### Bulk loading

```rust
let mut a = acc2oid.appender(&mut txn)?;
for (acc, oid) in sorted { a.push(acc, oid)?; }
```

The appender borrows the transaction exclusively. Nothing else can change the
tree between two calls, so it may keep its cursor and position. Two warnings
from the speed work:

* Keeping a page across one put's steps was tried. It gained 1-3% on x86-64
  and nothing on arm64. Keeping it across puts has not been tried.
* Appending through a cursor in the C API is now 2.3-2.6 times C's time,
  worse than a plain append. So an appender is not faster just because it
  holds a cursor. Measure it before promising speed.

What happens when an item is out of order needs care. `APPEND` checks the
key. `APPEND_DUP` checks only the value within its key, and not the key. The
typed appender for duplicates should say exactly what it checks.

### Changing entries while scanning

heed makes this `unsafe`, because its items can point into pages that the
change moves. With a cursor that lends one entry at a time it is safe:

```rust
let mut c = users.cursor_mut(&mut txn)?;
while let Some(entry) = c.next()? {
    if entry.value()?.is_empty() { entry.delete()?; }   // consumes the entry
}
```

This is not a Rust `Iterator`, because each entry borrows the cursor. A
`retain(|key, value| bool)` method covers the most common case. Tests must
check that deleting neither skips nor repeats an entry, also at the last
entry of a page and among duplicates.

## Environment and transactions

* **Opening.** Presets may be clearer than raw flags: `read_only`,
  `single_file` (`NO_SUB_DIR`), `no_lock`. The core makes `no_lock` safe
  inside one process. Other processes stay the caller's responsibility.
* **Opening twice.** The core refuses it with `EBUSY` unless `NO_LOCK` is
  set. An `Env` that is cheap to clone covers most reasons to open twice.
* **Wrong environment.** A table from one environment used with a transaction
  of another must give an error. The core's handle is a plain number and does
  not know its environment, so the typed table has to remember it. The check
  is one comparison per call. Its cost should be measured.
* **Threads.** Read transactions can move between threads. Write transactions
  cannot, because the lock belongs to the thread. Async programs need a
  writer thread. That is a documentation example, not a feature.
* **Long-lived read transactions** keep old pages from being reused, and the
  file grows. The documentation should say so early.
* **Renewing.** `ReusableRoTxn` exists for the C API. Starting a read
  transaction costs 65-84 ns on Linux x86-64 through the C API when renewed
  (C: 10-12 ns). Whether to expose reuse can wait for a user who needs it.

### Growing the map

Blast computes the size it needs before each batch. Monero stops all
transactions to grow. The core is more relaxed: readers may stay open, but
not a write transaction of the same process.

Proposal: no automatic growth. On 64-bit systems a large map size costs only
address space, so the documentation recommends choosing a generous one. The
error `MapFull` is a clear, separate case. A helper that runs a closure, and
runs it again with a larger map after `MapFull`, could come later. The closure
must then be safe to run twice, which is a trap for side effects.

## Every LMDB feature

| LMDB | Typed form |
|---|---|
| get, put, del | `get`, `put`, `delete` |
| `NOOVERWRITE`, `NODUPDATA` | `insert_new`, which returns whether it stored |
| `RESERVE` | `put_with(len, \|buf\| ..)`, plain tables only |
| `APPEND`, `APPENDDUP` | `appender` |
| `CURRENT` | `entry.replace(value)` on a write cursor |
| `MULTIPLE`, `GET_MULTIPLE` | chunks, only for fixed-size values |
| `SET`, `SET_KEY`, `SET_RANGE` | `get`, `range`, `seek` |
| `GET_BOTH`, `GET_BOTH_RANGE` | `contains(key, value)`, `values_from` |
| first, last, next, prev and their dup forms | iterators and cursors |
| `DUPSORT`, `DUPFIXED`, `INTEGERKEY` and the other key flags | follow from the table type and the codecs |
| custom comparison | order trait |
| nested transactions | `txn.nested()` |
| drop, clear, stat | `drop`, `clear`, `len`, `stat` |
| sync, copy, compacting copy, reader list and check | same names on `Env` |
| two-phase commit, rollback, `PREV_SNAPSHOT`, incremental backup | use the core directly at first |
| `NOSYNC`, `NOMETASYNC`, `MAPASYNC`, `WRITEMAP`, `NORDAHEAD` | options, each with its risk documented |
| `NOTLS`, `FIXEDMAP`, `NOMEMINIT` | not exposed: always on, or ignored |
| encryption, checksums | not in rlmdb |

There must always be a way down: the typed table gives its `Dbi`, and the
core's calls accept the same transaction. Nobody gets stuck on a missing
typed method.

Not planned: several threads reading the uncommitted data of one write
transaction. heed has it through its own patch to LMDB. C LMDB does not.

## Blast as the first user

| Blast table | Key | Values | Database flags |
|---|---|---|---|
| `acc2oid` | accession, as text | OID, little-endian `i32` | dup-sorted, fixed size |
| `taxid2offset` | tax ID, little-endian `i32` | offset, little-endian `u64` | dup-sorted, fixed size |
| volume names | volume number, little-endian `u32` | text | integer key |
| volume info | volume number, little-endian `u32` | number of OIDs | integer key |

LMDB reads integer keys in native byte order. Blast's little-endian volume
keys are therefore right on little-endian machines only.

Duplicate OIDs of one accession are sorted by their bytes, not by number.
Blast sorts its input the same way for that reason. The appender should
accept exactly this order, and the codec should be able to sort by it, so
that blast does not need its own comparison.

What blast could gain:

1. **Less `unsafe`.** Its wrapper passes raw environment pointers out of a
   global list that counts references by hand. A cloned `Env` inside a struct
   that also holds the opened tables replaces both.
2. **No manual decoding.** Today it indexes into the bytes (`d[0]`, `d[1]`),
   which panics if a value is too short. A codec returns an error.
3. **No check for a cut-off file.** Blast compares the file size itself,
   because C LMDB crashes when it reads past the end. rlmdb returns an error.
4. **Fewer syncs when building.** It commits every 40,000 entries, and each
   commit waits for the disk. The file is built once and can be built again.
   One option is `NO_SYNC` with one sync at the end. Another is a single
   transaction. Both change what a crash leaves behind, and a single
   transaction also changes the file's layout. That difference would have to
   be explained against NCBI's files.

None of this changes blast now. Changes there need their own go-ahead.

Also unknown is how much of blast's time is spent in LMDB. Measure that
before shaping the API around its speed.

## Work needed in the core

* A read transaction that owns its environment. `RoTxn<'env>` borrows it
  today. The typed crate should have no `unsafe`, so it cannot build this
  from outside.
* Possibly an appender that keeps its position between puts.
* Duplicates are the slowest area: 2.2-2.4 times C's time on Linux x86-64 for
  inserts. The typed API inherits that.

## Order of work

1. Settle the open questions below.
2. Write signatures and documentation only, for the types above. Write the
   blast tables and some of heed's examples against them, to find what is
   awkward.
3. Review by the owner.
4. Implement in a separate crate with `forbid(unsafe_code)`: codecs, reading,
   writing, bulk loading, then editing while scanning.
5. Test against the core with random operations and a model. Check that C can
   read every file it writes. Add compile-fail tests for the borrowing rules.
6. Compare its speed with the core. The typed layer should add nothing that
   can be measured.

## Open questions

1. **One database type or two?** I suggest two. It prevents real mistakes,
   and costs some edits when moving from heed.
2. **heed's names or clearer ones?** I suggest heed's names wherever the
   meaning is the same, and new names where it differs.
3. **heed's codec traits, or our own?** Using the `heed-traits` crate lets
   existing codecs work unchanged. Our own avoid allocation and can state
   their key order. I suggest our own, with an adapter if someone needs it.
4. **Should `range` be limited to codecs with a known order?** I suggest yes.
   The alternative is a warning in the documentation.
5. **Should opening fail if the stored flags differ from the codec's?** I
   suggest yes, with an explicit way around it for files made by others. C
   ignores the difference.
6. **A new crate name?** It is needed before publishing, not before writing.
