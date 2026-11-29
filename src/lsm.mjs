// strata: a log-structured merge-tree storage engine.
//
// The write path: append to the WAL and fsync, then insert into the
// skiplist memtable. When the memtable fills, it is flushed to an immutable
// SSTable in L0 and the WAL is rotated. When L0 grows past its threshold,
// all of L0 (plus any overlapping L1 tables) is merged into fresh L1
// tables, dropping overwritten versions and tombstones that no live
// snapshot can still see.
//
// Reads check the memtable first, then L0 newest-first, then the one L1
// table whose key range contains the key. Scans k-way merge every source
// so the caller sees one sorted stream with exactly one version per key.

import fs from 'node:fs';
import path from 'node:path';
import { DEL, PUT, compareEntries } from './codec.mjs';
import { Skiplist } from './skiplist.mjs';
import { SSTableReader, SSTableWriter } from './sstable.mjs';
import { Wal } from './wal.mjs';

// A minimal binary heap for the k-way merge.
class MinHeap {
  constructor(compare) {
    this.compare = compare;
    this.items = [];
  }

  get size() {
    return this.items.length;
  }

  push(item) {
    const items = this.items;
    items.push(item);
    let i = items.length - 1;
    while (i > 0) {
      const parent = (i - 1) >> 1;
      if (this.compare(items[i], items[parent]) >= 0) break;
      [items[i], items[parent]] = [items[parent], items[i]];
      i = parent;
    }
  }

  pop() {
    const items = this.items;
    const top = items[0];
    const last = items.pop();
    if (items.length > 0) {
      items[0] = last;
      let i = 0;
      for (;;) {
        const left = 2 * i + 1;
        const right = left + 1;
        let smallest = i;
        if (left < items.length && this.compare(items[left], items[smallest]) < 0) smallest = left;
        if (right < items.length && this.compare(items[right], items[smallest]) < 0) smallest = right;
        if (smallest === i) break;
        [items[i], items[smallest]] = [items[smallest], items[i]];
        i = smallest;
      }
    }
    return top;
  }
}

// Merge several (key asc, seq desc) entry streams into one sorted stream.
function* mergeSorted(sources) {
  const heap = new MinHeap((a, b) => compareEntries(a.entry, b.entry));
  const iters = sources.map((s) => s[Symbol.iterator]());
  iters.forEach((it, i) => {
    const r = it.next();
    if (!r.done) heap.push({ entry: r.value, i });
  });
  while (heap.size > 0) {
    const { entry, i } = heap.pop();
    yield entry;
    const r = iters[i].next();
    if (!r.done) heap.push({ entry: r.value, i });
  }
}

// Group a sorted entry stream by key. Each group is seq-descending.
function* groupByKey(entries) {
  let group = null;
  for (const entry of entries) {
    if (!group || group[0].key !== entry.key) {
      if (group) yield group;
      group = [entry];
    } else {
      group.push(entry);
    }
  }
  if (group) yield group;
}

// Decide which versions of one key survive a compaction into the bottom
// level. The newest version always survives, plus the newest version
// visible to each live snapshot. A tombstone survives only when an older
// version is kept behind it (otherwise it would hide nothing and can go).
function selectRetainedVersions(group, activeSnapshots) {
  const needed = new Set([0]);
  for (const snapshotSeq of activeSnapshots) {
    for (let i = 0; i < group.length; i++) {
      if (group[i].seq <= snapshotSeq) {
        needed.add(i);
        break;
      }
    }
  }
  if (group[0].type === DEL && needed.size === 1) return [];
  return group.filter((_, i) => needed.has(i));
}

export class Strata {
  constructor(dir, opts = {}) {
    this.dir = dir;
    this.opts = {
      memtableEntries: opts.memtableEntries ?? 1000,
      memtableBytes: opts.memtableBytes ?? 256 * 1024,
      l0CompactionThreshold: opts.l0CompactionThreshold ?? 4,
      sstableTargetSize: opts.sstableTargetSize ?? 64 * 1024,
    };
    this.memtable = new Skiplist();
    this.levels = { 0: [], 1: [] };
    this.lastSeq = 0;
    this.lastFlushedSeq = 0;
    this.nextTableId = 1;
    this.snapshots = new Set();
    this.wal = null;
    this.recovered = { entries: 0, torn: false };
  }

  static open(dir, opts = {}) {
    fs.mkdirSync(dir, { recursive: true });
    const db = new Strata(dir, opts);
    const manifestPath = path.join(dir, 'MANIFEST.json');
    if (fs.existsSync(manifestPath)) {
      const manifest = JSON.parse(fs.readFileSync(manifestPath, 'utf8'));
      db.lastSeq = manifest.lastSeq ?? 0;
      db.lastFlushedSeq = manifest.lastFlushedSeq ?? 0;
      db.nextTableId = manifest.nextTableId ?? 1;
      for (const level of [0, 1]) {
        for (const meta of manifest.levels?.[String(level)] ?? []) {
          db.levels[level].push({
            meta,
            reader: new SSTableReader(path.join(dir, meta.file)),
          });
        }
      }
    }
    db.wal = new Wal(path.join(dir, 'wal.log'));
    const { entries, maxSeq, torn } = db.wal.replay((entry) => {
      // Entries at or below lastFlushedSeq are already in an SSTable;
      // they can only be in the WAL if we crashed mid-rotation.
      if (entry.seq <= db.lastFlushedSeq) return;
      db.memtable.put(entry);
    });
    db.lastSeq = Math.max(db.lastSeq, maxSeq);
    db.recovered = { entries, torn };
    return db;
  }

  saveManifest() {
    const manifest = {
      version: 1,
      lastSeq: this.lastSeq,
      lastFlushedSeq: this.lastFlushedSeq,
      nextTableId: this.nextTableId,
      levels: {
        0: this.levels[0].map((t) => t.meta),
        1: this.levels[1].map((t) => t.meta),
      },
    };
    const tmp = path.join(this.dir, 'MANIFEST.json.tmp');
    const fd = fs.openSync(tmp, 'w');
    fs.writeSync(fd, JSON.stringify(manifest, null, 2));
    fs.fsyncSync(fd);
    fs.closeSync(fd);
    fs.renameSync(tmp, path.join(this.dir, 'MANIFEST.json'));
  }

  async put(key, value, { sync = true } = {}) {
    const seq = ++this.lastSeq;
    const entry = { key, seq, type: PUT, value };
    this.wal.append(entry, sync);
    this.memtable.put(entry);
    if (this.memtable.size >= this.opts.memtableEntries || this.memtable.bytes >= this.opts.memtableBytes) {
      await this.flush();
    }
    return seq;
  }

  async del(key, { sync = true } = {}) {
    const seq = ++this.lastSeq;
    const entry = { key, seq, type: DEL, value: null };
    this.wal.append(entry, sync);
    this.memtable.put(entry);
    if (this.memtable.size >= this.opts.memtableEntries || this.memtable.bytes >= this.opts.memtableBytes) {
      await this.flush();
    }
    return seq;
  }

  // Newest value of key visible at maxSeq, or null when missing or deleted.
  get(key, snapshotSeq = null) {
    const maxSeq = snapshotSeq ?? this.lastSeq;
    const mem = this.memtable.get(key, maxSeq);
    if (mem) return mem.type === PUT ? mem.value : null;
    for (const table of this.levels[0]) {
      const entry = table.reader.get(key, maxSeq);
      if (entry) return entry.type === PUT ? entry.value : null;
    }
    for (const table of this.levels[1]) {
      if (key < table.meta.minKey || key > table.meta.maxKey) continue;
      const entry = table.reader.get(key, maxSeq);
      if (entry) return entry.type === PUT ? entry.value : null;
    }
    return null;
  }

  // A snapshot pins a sequence number: reads at that seq see the database
  // exactly as it was, even after later overwrites and compactions.
  snapshot() {
    const seq = this.lastSeq;
    this.snapshots.add(seq);
    return seq;
  }

  releaseSnapshot(seq) {
    this.snapshots.delete(seq);
  }

  // Sorted scan with exactly one version per key. Options: from (inclusive),
  // to (exclusive), prefix, limit, snapshot.
  *scan({ from = '', to = null, prefix = null, limit = Infinity, snapshot = null } = {}) {
    const maxSeq = snapshot ?? this.lastSeq;
    const sources = [
      this.memtable.entries(),
      ...this.levels[0].map((t) => t.reader.entries()),
      ...this.levels[1].map((t) => t.reader.entries()),
    ];
    let yielded = 0;
    for (const group of groupByKey(mergeSorted(sources))) {
      const key = group[0].key;
      if (key < from) continue;
      if (to !== null && key >= to) break;
      if (prefix !== null && !key.startsWith(prefix)) continue;
      let visible = null;
      for (const entry of group) {
        if (entry.seq <= maxSeq) {
          visible = entry;
          break;
        }
      }
      if (!visible || visible.type === DEL) continue;
      yield { key, value: visible.value, seq: visible.seq };
      if (++yielded >= limit) break;
    }
  }

  async flush() {
    if (this.memtable.size === 0) return null;
    const tableId = this.nextTableId++;
    const file = `sst-${String(tableId).padStart(6, '0')}.sst`;
    const meta = SSTableWriter.write(path.join(this.dir, file), this.memtable.entries());
    this.levels[0].unshift({ meta, reader: new SSTableReader(path.join(this.dir, file)) });
    this.lastFlushedSeq = this.lastSeq;
    this.saveManifest();
    // Rotate the WAL: everything in it is now durable in the SSTable.
    this.wal.close();
    fs.unlinkSync(path.join(this.dir, 'wal.log'));
    this.wal = new Wal(path.join(this.dir, 'wal.log'));
    this.memtable = new Skiplist();
    if (this.levels[0].length > this.opts.l0CompactionThreshold) {
      await this.compact();
    }
    return meta;
  }

  // Merge all of L0 plus overlapping L1 tables into fresh L1 tables.
  async compact() {
    const l0 = this.levels[0];
    if (l0.length === 0) return [];
    let lo = null;
    let hi = null;
    for (const t of l0) {
      if (lo === null || t.meta.minKey < lo) lo = t.meta.minKey;
      if (hi === null || t.meta.maxKey > hi) hi = t.meta.maxKey;
    }
    const overlapping = this.levels[1].filter((t) => t.meta.minKey <= hi && t.meta.maxKey >= lo);
    const inputs = [...l0, ...overlapping];
    const sources = inputs.map((t) => t.reader.entries());
    const retained = [];
    for (const group of groupByKey(mergeSorted(sources))) {
      retained.push(...selectRetainedVersions(group, this.snapshots));
    }
    const newTables = [];
    let chunk = [];
    let chunkBytes = 0;
    const flushChunk = () => {
      if (chunk.length === 0) return;
      const tableId = this.nextTableId++;
      const file = `sst-${String(tableId).padStart(6, '0')}.sst`;
      const meta = SSTableWriter.write(path.join(this.dir, file), chunk);
      newTables.push({ meta, reader: new SSTableReader(path.join(this.dir, file)) });
      chunk = [];
      chunkBytes = 0;
    };
    for (const entry of retained) {
      const size = entry.key.length + (entry.value ? entry.value.length : 0) + 17;
      if (chunk.length > 0 && chunkBytes + size > this.opts.sstableTargetSize) flushChunk();
      chunk.push(entry);
      chunkBytes += size;
    }
    flushChunk();
    const inputFiles = new Set(inputs.map((t) => t.meta.file));
    this.levels[0] = [];
    this.levels[1] = [...this.levels[1].filter((t) => !inputFiles.has(t.meta.file)), ...newTables].sort((a, b) =>
      a.meta.minKey < b.meta.minKey ? -1 : 1,
    );
    this.saveManifest();
    for (const table of inputs) {
      table.reader.close();
      fs.unlinkSync(path.join(this.dir, table.meta.file));
    }
    return newTables.map((t) => t.meta);
  }

  stats() {
    const levelStats = [0, 1].map((level) => ({
      level,
      tables: this.levels[level].length,
      entries: this.levels[level].reduce((n, t) => n + t.meta.count, 0),
      bytes: this.levels[level].reduce((n, t) => n + t.meta.bytes, 0),
    }));
    const readers = [...this.levels[0], ...this.levels[1]].map((t) => t.reader);
    return {
      lastSeq: this.lastSeq,
      memtableEntries: this.memtable.size,
      memtableBytes: this.memtable.bytes,
      walBytes: this.wal ? fs.fstatSync(this.wal.fd).size : 0,
      levels: levelStats,
      snapshots: this.snapshots.size,
      bloomRejects: readers.reduce((n, r) => n + r.bloomRejects, 0),
      blocksRead: readers.reduce((n, r) => n + r.blocksRead, 0),
      recovered: this.recovered,
    };
  }

  close() {
    this.saveManifest();
    if (this.wal) this.wal.close();
    for (const level of [0, 1]) {
      for (const table of this.levels[level]) table.reader.close();
    }
  }
}
