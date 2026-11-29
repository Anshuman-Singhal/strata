# strata: architecture and deep dive

This document explains how strata works on the inside: the file formats, the
write and read paths, why each piece is shaped the way it is, and where the
simplifications are. It describes the code as it exists in `src/`. If the two
ever disagree, the code is right and this file has a bug.

For a quick start and the command list, see the README. This is the longer
read for someone who wants to understand the engine, or change it.

## What strata is, and why it is built this way

strata is a key-value store for string keys and string values, built on a
log-structured merge-tree (LSM tree). The LSM design exists to make writes
cheap: instead of updating a sorted structure on disk for every write, you
append the write to a log, keep it in a sorted structure in memory, and
periodically flush that structure to disk as an immutable sorted file.
Reads then have to check a few places instead of one, and a background
merge process (compaction) keeps the number of places small and throws
away versions nobody can see anymore.

That is the tradeoff the whole design makes, and every component below is
one side of it:

- The write-ahead log (WAL) makes the in-memory writes durable.
- The memtable holds recent writes in sorted order.
- SSTables are the flushed, immutable sorted files.
- Compaction merges SSTables and reclaims space.
- Sequence numbers and snapshots give reads a consistent view while all
  of this is happening underneath.

Production engines (RocksDB, LevelDB, Cassandra) add many levels, caches,
concurrency, and repair machinery on top of the same skeleton. strata
keeps the skeleton and stops there: two levels, one writer, synchronous
file IO, no dependencies. The point is that the core mechanisms (durability,
recovery, version retention, merge logic) are the real ones, at a size a
reader can hold in their head.

## The one ordering rule everything depends on

Every entry in the system is a record `{ key, seq, type, value }`, where
`type` is PUT (1) or DEL (0, a tombstone) and `seq` is a sequence number
from a single counter that increases by one on every put and delete.

Entries are always ordered by **key ascending, then seq descending**
(`compareEntries` in `src/codec.mjs`). The newest version of a key sorts
first. That single rule is what makes the rest simple:

- A point lookup can stop at the first version it finds.
- A scan can merge sorted streams and take the first visible version
  per key.
- Compaction can walk one merged stream and decide, per key, which
  versions to keep.

## Component map

| File | Responsibility |
| --- | --- |
| `src/lsm.mjs` | The engine (`Strata` class): open and recovery, write path, point reads, scans, snapshots, flush, compaction, manifest, stats. Also holds the binary heap and the k-way merge used by scans and compaction. |
| `src/skiplist.mjs` | The memtable. A skiplist keyed by string; each node holds all versions of its key, newest first. |
| `src/wal.mjs` | The write-ahead log: append with optional fsync, replay on open, truncate a torn tail. |
| `src/sstable.mjs` | The on-disk table format: `SSTableWriter` packs sorted entries into 4 KiB blocks with a sparse index and a bloom filter; `SSTableReader` loads the index and filter, then answers lookups by reading single blocks. |
| `src/codec.mjs` | The binary encoding shared by the WAL and SSTable blocks, plus the entry ordering comparator. |
| `src/bloom.mjs` | The bloom filter: FNV-1a hashing with double hashing, 7 hash functions, 10 bits per key by default. |
| `src/crc.mjs` | Table-driven CRC-32 (IEEE) used to checksum WAL records. |
| `bin/cli.mjs` | One-shot command shell: put, get, del, scan, stats, compact against a data directory. |
| `bin/demo.mjs` | Narrated end-to-end run with PASS/FAIL checks for each feature. |
| `bin/bench.mjs` | Throughput numbers: 20k sequential writes (fsync off), 20k random reads, one full scan. |
| `bin/crash-writer.mjs` | Test helper: writes N records, then exits with code 9 without closing, to simulate a crash. |
| `test/strata.test.mjs` | The `node:test` suite described under Correctness below. |

## How state is stored

A database is one directory. It contains:

```
MANIFEST.json   which SSTables exist, per level, plus counters
wal.log         the current write-ahead log
sst-000001.sst  immutable sorted tables, numbered by creation order
sst-000002.sst
...
```

### The manifest

`MANIFEST.json` is the source of truth for which tables are live:

```json
{
  "version": 1,
  "lastSeq": 1204,
  "lastFlushedSeq": 1000,
  "nextTableId": 7,
  "levels": {
    "0": [ { "file": "sst-000006.sst", "minKey": "...", "maxKey": "...", "count": 250, "bytes": 18233 } ],
    "1": [ ]
  }
}
```

Each table entry records its file name, smallest and largest key, entry
count, and byte size. `lastFlushedSeq` matters for recovery: it marks the
highest sequence number known to be inside an SSTable, so WAL replay can
skip anything at or below it (see the rotation protocol below).

The manifest is written by writing `MANIFEST.json.tmp`, fsyncing it, and
renaming it over `MANIFEST.json`. A crash mid-write leaves either the old
manifest or the new one, never a half-written file.

### The WAL record format

From `src/codec.mjs`. One entry encodes as:

```
seq:u64  type:u8 (1 = put, 0 = delete)  keyLen:u32  valLen:u32  key bytes  value bytes
```

All integers are little-endian. The header is 17 bytes. A delete stores a
zero value length and a null value in memory. A WAL record is that entry
with a CRC-32 prefix:

```
crc32:u32  entry bytes...
```

The CRC covers the entry bytes only. On replay, the first record whose
CRC does not match, or that runs past the end of the file, marks the torn
tail: everything from there on is discarded and the file is truncated at
that offset.

### The SSTable format

From `src/sstable.mjs`. A table file is, in order:

```
data blocks    entries packed until adding another would pass 4 KiB
index block    [count:u32] then per block [keyLen:u32][offset:u64][len:u32][firstKey]
bloom filter   [numBits:u32][numHashes:u32][bit array]
footer (32 B)  [indexOffset:u64][indexLen:u32][bloomOffset:u64][bloomLen:u32][magic:u32][version:u32]
```

The magic is `0x53545254` ("STRT") and the format version is 1. The reader
validates the magic when it opens a table and throws if it does not match.

Notes on the format:

- The index is sparse: one entry per block, keyed by the first key in the
  block. It is small enough to load fully into memory at open, along with
  the bloom filter. Data blocks are read on demand, one at a time.
- An entry larger than 4 KiB gets a block to itself, larger than 4 KiB.
  The writer only flushes the current block before adding an entry if the
  block is non-empty.
- Blocks have no checksum and there is no compression. A corrupt block
  decodes entry by entry until decoding fails, then the reader stops that
  block. Only the WAL gets CRC protection, because the WAL is the file
  that can have a torn tail from a crash mid-append. SSTables are written
  once, fsynced, and never modified.

## The write path

`put(key, value)` and `del(key)` in `Strata` do the same four steps:

1. Take the next sequence number (`++this.lastSeq`).
2. Append the entry to the WAL. With the default `sync: true`, the record
   is fsynced before the call continues. `{ sync: false }` skips the
   fsync and gives up the crash guarantee for that write; the benchmark
   uses it, normal callers should not.
3. Insert the entry into the memtable skiplist.
4. If the memtable has reached `memtableEntries` (default 1000) entries
   or `memtableBytes` (default 256 KiB) of estimated size, flush.

The ordering of steps 2 and 3 is the durability contract: memory is never
ahead of the log, so replaying the log after a crash rebuilds exactly the
memtable the process had for every acknowledged write.

Deletes are writes. `del` appends a tombstone entry with type DEL and no
value. The key disappears from reads immediately, but the tombstone has
to travel through flush and compaction before the space is reclaimed,
because older versions of the key may still sit in SSTables below it.

## The read path

### Point reads: `get(key, snapshotSeq?)`

`get` checks sources from newest to oldest and returns the first version
of the key with `seq <= maxSeq`, where `maxSeq` is the snapshot sequence
if one is given, else the current `lastSeq`:

1. The memtable.
2. L0 tables, newest first. `flush` unshifts new tables onto the front of
   the L0 list, so list order is recency order.
3. L1 tables whose `[minKey, maxKey]` range contains the key. L1 tables
   never overlap each other, so at most one can match.

First hit wins, and this is correct only because of two invariants: every
source stores versions newest-first, and the sources themselves are
checked in recency order (memtable is newer than any L0 table, L0 is
newer than L1). A DEL result returns null, same as a missing key.

Inside an SSTable, a lookup is: check the bloom filter (a "no" ends the
lookup with zero disk reads, and increments the `bloomRejects` counter in
stats), binary-search the sparse index for the last block whose first key
is at or below the target, read that one block, and scan it linearly.
Scans and gets read blocks with synchronous `readSync` calls; there is no
block cache.

### Scans: `scan({ from, to, prefix, limit, snapshot })`

A scan merges every source at once: the memtable iterator, every L0
reader, and every L1 reader. Each source yields entries in (key asc, seq
desc) order, and `mergeSorted` combines them with a binary heap keyed by
the same comparator, so the merged stream is also in that order.
`groupByKey` then groups the stream by key, and for each key the scan
picks the first version visible at the read sequence, skips it if it is a
tombstone, and yields `{ key, value, seq }`.

The filters are applied on the merged stream: keys before `from` are
skipped, iteration stops at `to` (exclusive), keys not matching `prefix`
are skipped, and yielding stops at `limit`. The scan does not seek: a
prefix scan still merges all sources from the beginning. That is a
deliberate simplicity tradeoff. The heap holds one entry per source, so
memory stays flat regardless of table sizes, but a narrow scan pays the
merge cost of the full key range up to its end.

## Flush and the WAL rotation protocol

`flush()` turns the memtable into an L0 table:

1. Write all memtable entries (already in sorted order) as a new SSTable
   with the next table id, and fsync it.
2. Add the table to the front of L0, set `lastFlushedSeq = lastSeq`, and
   save the manifest.
3. Rotate the WAL: close it, delete `wal.log`, open a fresh one, and
   replace the memtable with an empty skiplist.
4. If L0 now has more than `l0CompactionThreshold` (default 4) tables,
   run a compaction.

The order of steps 2 and 3 is the interesting part. If the process
crashes after the manifest is saved but before the old WAL is deleted,
the reopened database sees a WAL full of entries that are already in the
new SSTable. Replay handles this: `Strata.open` skips any WAL entry with
`seq <= lastFlushedSeq`. If the crash happens before the manifest save,
the new SSTable file is simply not referenced by the old manifest and
the WAL replays normally. The orphan SSTable file is left on disk (see
Limitations).

`close()` does not flush. It saves the manifest and closes the WAL and
table file descriptors. Unflushed data survives a clean close because
the WAL is still there on the next open.

## Compaction

`compact()` merges all of L0 plus the L1 tables that overlap L0's key
range into fresh L1 tables:

1. Compute the key range `[lo, hi]` covered by L0. Overlapping L1 tables
   are those with `minKey <= hi` and `maxKey >= lo`.
2. Merge all input tables with the same heap merge as scans, group by
   key, and decide per key which versions survive (next section).
3. Write the survivors out as new L1 tables, splitting whenever the
   running size estimate (key length + value length + 17 header bytes)
   would pass `sstableTargetSize` (default 64 KiB).
4. Swap the levels in memory: L0 becomes empty, L1 becomes the
   non-overlapping old tables plus the new ones, sorted by `minKey`.
   Save the manifest.
5. Close and delete the input table files.

As with flush, the manifest is saved before any input file is deleted,
so a crash in between leaves orphan files rather than missing data.

Compaction is all-or-nothing across L0: there is no partial picking of
L0 tables and no second compaction level. With two levels total, L1 is
the bottom level, which is what makes the version rules below safe.

### Which versions survive: `selectRetainedVersions`

For one key's versions, newest first, compaction keeps:

- The newest version, always.
- For each live snapshot, the newest version with `seq <= snapshotSeq`
  (the version that snapshot reads).

Everything else is dropped. One special case: if the newest version is a
tombstone and it is the only version that would be kept, the whole group
is dropped, tombstone included. That is safe only at the bottom level:
there is nothing below L1 for the tombstone to hide. If this engine ever
grew an L2, tombstones would have to survive compaction into L1.

This is also why releasing snapshots matters. A snapshot that is never
released pins one version of every key it can see, forever, through
every compaction.

## Snapshots

`snapshot()` returns the current `lastSeq` and records it in an in-memory
set. Passing that number to `get` or `scan` caps the visible sequence,
so the read sees the database exactly as it was at that moment, even if
keys were overwritten or deleted afterwards. `releaseSnapshot(seq)`
removes it from the set, which lets the next compaction drop the pinned
versions.

Snapshots cost nothing at read time beyond the sequence comparison, and
nothing at write time at all. The cost shows up in compaction, which has
to retain pinned versions. Snapshots live only in memory: they do not
survive `close()` or a restart.

## Design decisions and tradeoffs

**Skiplist memtable.** The memtable needs sorted iteration, point lookup,
and insertion, all in memory. A skiplist gives expected O(log n) lookup
and insert with very little code (about 100 lines), and iterating it is
just walking the level-0 chain. Each node holds a version list for its
key, newest first (insertions `unshift`), so keeping every version for
snapshots needs no extra structure. Levels are chosen randomly with
p = 0.5 up to 12 levels. The alternative, a balanced tree, is more code
for the same job here; a sorted array would make inserts O(n).

**Sequence numbers instead of timestamps.** One counter orders all
versions, makes snapshot semantics a single integer comparison, and
makes WAL replay deterministic. The counter is stored in the manifest
and rebuilt from the WAL's maximum sequence on open.

**Bloom filter settings.** 10 bits per key and 7 hash functions, which
is the standard pairing for roughly a 1% false positive rate. The writer
sizes the filter by entry count (including older versions of a key, so
multi-version tables get a slightly larger filter than the distinct-key
count alone would need). Hashing is FNV-1a with two seeds combined by
double hashing: `h1 + i * h2`, with `h2` forced odd. That gets 7
independent-looking positions out of 2 hash computations. False
positives cost one wasted block read; false negatives would return
wrong answers, and the tests check they never happen.

**4 KiB blocks and a sparse index.** Blocks are the unit of disk IO for
reads: small enough that reading one block for a point lookup is cheap,
large enough that the per-block index stays tiny. There is no block
cache, so every lookup that passes the bloom filter costs one block
read. `stats()` exposes `blocksRead` and `bloomRejects` so this is
measurable rather than assumed.

**Synchronous IO everywhere.** All file operations use the `fs.*Sync`
APIs. `put` and `del` are declared `async` only because they may trigger
a flush or compaction; the work itself blocks the event loop. For a
single-writer teaching engine this keeps the ordering guarantees easy to
reason about: there is no interleaving to get wrong. It is the wrong
choice for a server handling concurrent requests.

**CRC only on the WAL.** The WAL is appended to by a live process and is
the one file that can end in a half-written record after a crash, so it
is the one that needs per-record checksums. SSTables are written in one
pass, fsynced, and never touched again; the format settles for a magic
number check at open.

**Two levels.** L0 (recent flushes, tables may overlap) and L1 (merged,
non-overlapping) is the smallest shape that still has real compaction:
overlap resolution, version retention, tombstone dropping. More levels
would spread compaction work out and reduce write amplification on large
datasets, at the cost of more read sources and more bookkeeping. At this
scale the simple version is the honest one.

## Correctness: what the tests establish, and what they do not

Run with `npm test` (Node's built-in test runner). The suite has 9 tests:

| Test | What it establishes |
| --- | --- |
| basic put/get/del survives a reopen | Writes, overwrites, and deletes persist across close and open. |
| snapshot isolation | A snapshot reads pre-overwrite and pre-delete values while head reads the new state. |
| random operations vs an oracle | 3,000 seeded random puts and deletes over 200 keys, with a small memtable (50 entries), a low compaction threshold (2), and extra explicit compactions, verified key by key against an in-memory `Map`, including full scan order and contents. |
| prefix scan and limit | Prefix, `[from, to)` range, and limit filters return exactly the expected key sets. |
| torn WAL tail | Appending 6 garbage bytes to the WAL is detected on open (`recovered.torn` is true), earlier data survives, new writes work, and a second reopen is clean, proving the tail was truncated rather than re-detected forever. |
| crash without close | A child process writes 300 records and dies with exit code 9, no cleanup. Every fsynced record is present after reopen. |
| bloom filter (through the engine) | After 1,000 writes, a flush, and a compaction, 1,000 missing-key lookups return null and read fewer than 100 blocks total, so the filter decided nearly all of them. |
| compaction retention | With a live snapshot, compaction keeps the snapshot-visible versions and the tombstone hides the deleted key at head; after the snapshot is released, a second compaction can drop them, and head reads stay correct. |
| bloom filter unit | 10,000 inserted keys produce zero false negatives, and the false positive rate on 10,000 absent keys stays under 2%. |

The demo (`npm run demo`) repeats several of these checks as a narrated
run, including a 200-record crash and a torn tail written as plain text,
and prints the final engine stats.

Limits of this evidence, stated plainly:

- The oracle test is one fixed seed (1234) and one key space. It is a
  strong regression check, not a proof, and it does not interleave
  snapshot reads into the random workload.
- The crash test kills a process. It does not cut power, so it says
  nothing about whether the OS or disk honored fsync. No directory
  fsync is done after renames or file creation, which a power-loss
  proof would also need.
- Nothing tests concurrent access, because the engine does not support
  it: there is no file lock, and two `Strata` instances on one directory
  will corrupt each other's state.
- Performance is measured by `bin/bench.mjs` on whatever machine runs
  it. Treat its numbers as a smoke check, not a benchmark claim.

## Running it

Requires Node.js 20 or newer. There are no dependencies and no install
step beyond cloning.

```sh
npm run demo    # narrated feature run with PASS/FAIL checks
npm test        # the 9 tests above
npm run bench   # 20k writes (fsync off), 20k random reads, full scan
./demo.sh       # demo, then tests
```

Programmatic use:

```js
import { Strata } from './src/lsm.mjs';

const db = Strata.open('/tmp/mydb', { memtableEntries: 1000 });
await db.put('user:1', '{"name":"Ada","plan":"pro"}');
await db.del('user:2');
db.get('user:1');                          // string, or null
const snap = db.snapshot();                // pin this moment
[...db.scan({ prefix: 'user:', limit: 10 })];
await db.flush();                          // force memtable to an SSTable
await db.compact();                        // force an L0 to L1 merge
db.stats();                                // sizes, counters, recovery info
db.releaseSnapshot(snap);
db.close();
```

The CLI wraps the same calls one process at a time:

```sh
node bin/cli.mjs /tmp/mydb put user:1 '{"name":"Ada","plan":"pro"}'
node bin/cli.mjs /tmp/mydb get user:1
node bin/cli.mjs /tmp/mydb scan user:
node bin/cli.mjs /tmp/mydb stats
node bin/cli.mjs /tmp/mydb compact
```

Constructor options, all optional: `memtableEntries` (1000),
`memtableBytes` (256 KiB), `l0CompactionThreshold` (4), and
`sstableTargetSize` (64 KiB, the target size of tables written by
compaction; flushed tables are sized by the memtable limits instead).

## Extending it

Where new work plugs in, in rough order of how contained it is:

- **New scan or read behavior.** `Strata.get` and `Strata.scan` are the
  only read entry points. A reverse scan or a key-existence check goes
  here, on top of the same per-source iterators.
- **A different memtable.** `Strata` uses exactly five things from the
  skiplist: `put(entry)`, `get(key, maxSeq)`, `entries()`, `size`, and
  `bytes`. Anything with that interface and (key asc, seq desc)
  iteration can replace `src/skiplist.mjs`.
- **SSTable format changes.** The writer and reader in `src/sstable.mjs`
  are the only code that knows the byte layout. The footer already
  carries a version field (currently always 1): bump it and branch on it
  in the reader constructor to add, say, block checksums or compression
  without breaking old tables. The entry encoding itself lives in
  `src/codec.mjs` and is shared with the WAL, so changing it changes
  both formats at once.
- **Value or key types.** Keys and values are strings end to end, encoded
  as UTF-8 by `encodeEntry`. Binary values would start in the codec and
  the `Strata` API; ordering is defined by the JS `<` comparison on
  strings in `compareEntries` and the skiplist, so binary keys need a
  byte-wise comparator in both places to stay consistent.
- **More levels.** This is the big one. `this.levels` is a fixed
  `{ 0: [], 1: [] }`, `get` hardcodes the L0-then-L1 order, and
  `compact()` assumes its output level is the bottom. Generalizing means
  a level list, a per-level compaction picker, and revisiting the
  tombstone rule, which is only valid at the true bottom level.
- **Tuning.** Bloom bits per key is a constructor argument on
  `BloomFilter` (the SSTable writer uses the default of 10). Block size
  is the `BLOCK_SIZE` constant in `src/sstable.mjs`. Flush and
  compaction thresholds are the `Strata` options above.

## Known limitations

- **One writer, one process.** No locking, no concurrent access, no
  network interface. The API is a library, not a server.
- **Strings only.** Keys and values are UTF-8 strings. Ordering is
  lexicographic by JS string comparison, so numeric keys do not sort
  numerically ("10" sorts before "2").
- **Two levels, full-L0 compaction.** Every compaction rewrites all of
  L0 and the overlapping part of L1. Simple and predictable, with write
  amplification a multi-level engine would avoid.
- **Blocking IO.** Reads and fsyncs block the event loop. Fine for a
  CLI and for learning the mechanics; not fine under concurrent load.
- **Snapshots are memory-only.** They vanish on close, and an
  unreleased snapshot pins old versions through every compaction.
- **No SSTable integrity checks.** Beyond the magic number, a corrupted
  table is not detected; a damaged block silently yields fewer entries.
  Only the WAL is checksummed.
- **Orphan files are never cleaned up.** A crash during flush or
  compaction can leave `.sst` files that no manifest references. They
  waste disk and are ignored on open, but nothing reclaims them.
- **Rough size accounting.** The memtable byte count sums string lengths
  (counting the key again for each new version), not encoded byte sizes,
  so flush timing by bytes is approximate, and more so for non-ASCII
  text where UTF-8 bytes outnumber string characters.
- **Durability stops at the process boundary.** fsync is called on the
  WAL, on new SSTables, and on the manifest file, but never on the
  containing directory, and the crash tests simulate process death, not
  power loss.
