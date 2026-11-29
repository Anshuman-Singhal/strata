# strata

A log-structured merge-tree (LSM) storage engine, built from scratch in pure
Node.js. No dependencies, no API keys, no network. The same architecture that
powers RocksDB, LevelDB, and Cassandra, implemented end to end in about 1,300
lines (tests and tools included) that you can actually read.

For the full design (file formats, write and read paths, compaction rules,
tradeoffs, and limitations), see [ARCHITECTURE.md](ARCHITECTURE.md).

## What it does

- **Write-ahead log (WAL).** Every mutation is appended and fsynced before it
  touches memory. A crash can only lose data that was never acknowledged.
  On open, the log replays and any torn tail (a partial or corrupt record) is
  detected by CRC32 and truncated.
- **Skiplist memtable.** In-memory writes land in a skiplist that keeps every
  version of a key, newest first, so snapshots stay correct after overwrites.
- **SSTables.** When the memtable fills, it flushes to an immutable sorted
  table with 4 KiB data blocks, a sparse block index, and a bloom filter, so
  most missing-key lookups read zero blocks.
- **Leveled compaction.** When L0 grows past its threshold, all of L0 plus
  any overlapping L1 tables merge into fresh L1 tables. Overwritten versions
  and dead tombstones are dropped, but versions still visible to a live
  snapshot are kept.
- **Snapshots (MVCC reads).** `snapshot()` pins a sequence number. Reads at
  that number see the database exactly as it was, even after later overwrites,
  deletes, and compactions.
- **Range scans.** A k-way merge across the memtable and every SSTable yields
  one sorted stream with exactly one version per key, with prefix, range, and
  limit support.

## Why it matters

Almost every database a startup runs sits on an LSM tree, and almost no
engineer has ever built one. This project is the other side of the API: the
durability contract, the crash recovery, the merge logic, and the reason a
bloom filter exists. It is the kind of systems work that shows up in
infrastructure interviews, and it is small enough to read in one sitting.

## Run it

Requires Node.js 20 or newer. No install step: there are no dependencies.

```sh
npm run demo    # narrated run: writes, snapshots, compaction, bloom filter,
                # crash recovery, torn WAL repair, range scan (about 10 seconds)
npm test        # 9 tests, including a 3,000-operation oracle test and a real
                # child-process crash test
npm run bench   # 20k writes, 20k random reads, full scan, with timings
```

Or poke at it directly:

```sh
node bin/cli.mjs /tmp/mydb put user:1 '{"name":"Ada","plan":"pro"}'
node bin/cli.mjs /tmp/mydb get user:1
node bin/cli.mjs /tmp/mydb scan user:
node bin/cli.mjs /tmp/mydb stats
node bin/cli.mjs /tmp/mydb compact
```

## Layout

```
src/
  lsm.mjs       engine: write path, reads, snapshots, flush, compaction
  skiplist.mjs  memtable (versioned skiplist)
  wal.mjs       write-ahead log with CRC-checked replay and torn-tail repair
  sstable.mjs   SSTable writer and reader (blocks, sparse index, footer)
  bloom.mjs     bloom filter
  codec.mjs     binary record codec (entries ordered key asc, seq desc)
  crc.mjs       CRC-32
bin/
  demo.mjs          narrated demo with PASS/FAIL checks
  crash-writer.mjs  writes records, then dies without closing (crash test)
  bench.mjs         throughput benchmark
  cli.mjs           tiny command-line shell
test/
  strata.test.mjs   node:test suite
```

## What a recruiter should notice

- **Crash safety is tested, not claimed.** The test suite kills a child
  process mid-write (exit code 9, no cleanup) and proves every fsynced record
  survives; the demo corrupts the WAL tail and proves recovery truncates it
  and keeps serving.
- **Correctness is checked against an oracle.** A seeded random workload of
  3,000 puts and deletes, with flushes and compactions interleaved, is verified
  key by key against an in-memory map, including scan order and contents.
- **The hard parts are the real ones.** Version selection during compaction
  respects live snapshots, the merge iterator is a real k-way heap merge, and
  the WAL rotation protocol handles the crash-between-manifest-and-delete case
  by skipping already-flushed sequence numbers on replay.
- **It is honest about scope.** Two levels, string keys and values, one
  writer. The README says what it is and what it is not, and the code has no
  shortcuts hidden behind a dependency.
