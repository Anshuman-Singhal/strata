// strata tests. Run with: npm test
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { BloomFilter } from '../src/bloom.mjs';
import { Strata } from '../src/lsm.mjs';

const __dirname = path.dirname(fileURLToPath(import.meta.url));

function tmpdir(t) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'strata-test-'));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  return dir;
}

// Deterministic PRNG so the oracle test is reproducible.
function rng(seed) {
  let s = seed >>> 0;
  return () => {
    s = (s * 1664525 + 1013904223) >>> 0;
    return s / 0x100000000;
  };
}

test('basic put/get/del survives a reopen', async (t) => {
  const dir = tmpdir(t);
  let db = Strata.open(dir);
  await db.put('a', '1');
  await db.put('b', '2');
  await db.del('a');
  assert.equal(db.get('a'), null);
  assert.equal(db.get('b'), '2');
  db.close();
  db = Strata.open(dir);
  assert.equal(db.get('a'), null);
  assert.equal(db.get('b'), '2');
  db.close();
});

test('snapshot isolation: old reads see old values', async (t) => {
  const dir = tmpdir(t);
  const db = Strata.open(dir);
  await db.put('k', 'v1');
  const snap = db.snapshot();
  await db.put('k', 'v2');
  await db.put('other', 'x');
  await db.del('other');
  assert.equal(db.get('k', snap), 'v1');
  assert.equal(db.get('k'), 'v2');
  assert.equal(db.get('other', snap), null);
  assert.equal(db.get('other'), null);
  db.releaseSnapshot(snap);
  db.close();
});

test('random operations match an in-memory oracle across flushes and compaction', async (t) => {
  const dir = tmpdir(t);
  const db = Strata.open(dir, { memtableEntries: 50, l0CompactionThreshold: 2 });
  const oracle = new Map();
  const rand = rng(1234);
  const keys = Array.from({ length: 200 }, (_, i) => `key:${String(i).padStart(3, '0')}`);
  for (let i = 0; i < 3000; i++) {
    const key = keys[Math.floor(rand() * keys.length)];
    if (rand() < 0.2) {
      await db.del(key);
      oracle.delete(key);
    } else {
      const value = `v${i}`;
      await db.put(key, value);
      oracle.set(key, value);
    }
    if (i % 500 === 499) await db.compact();
  }
  await db.compact();
  for (const [key, value] of oracle) {
    assert.equal(db.get(key), value, `mismatch on ${key}`);
  }
  for (const key of keys) {
    if (!oracle.has(key)) assert.equal(db.get(key), null, `${key} should be deleted`);
  }
  const scanned = [...db.scan({})];
  assert.equal(scanned.length, oracle.size);
  const scannedKeys = scanned.map((r) => r.key);
  assert.deepEqual(scannedKeys, [...scannedKeys].sort());
  for (const row of scanned) assert.equal(row.value, oracle.get(row.key));
  db.close();
});

test('prefix scan and limit', async (t) => {
  const dir = tmpdir(t);
  const db = Strata.open(dir);
  for (const key of ['aa:1', 'aa:2', 'ab:1', 'b:1']) await db.put(key, key);
  assert.deepEqual([...db.scan({ prefix: 'aa:' })].map((r) => r.key), ['aa:1', 'aa:2']);
  assert.deepEqual([...db.scan({ from: 'aa:2', to: 'b:1' })].map((r) => r.key), ['aa:2', 'ab:1']);
  assert.deepEqual([...db.scan({ limit: 2 })].map((r) => r.key), ['aa:1', 'aa:2']);
  db.close();
});

test('torn WAL tail is truncated on recovery, earlier data survives', async (t) => {
  const dir = tmpdir(t);
  let db = Strata.open(dir);
  await db.put('good:1', 'a');
  await db.put('good:2', 'b');
  db.close();
  fs.appendFileSync(path.join(dir, 'wal.log'), Buffer.from([0xde, 0xad, 0xbe, 0xef, 0x00, 0x11]));
  db = Strata.open(dir);
  assert.equal(db.recovered.torn, true);
  assert.equal(db.get('good:1'), 'a');
  assert.equal(db.get('good:2'), 'b');
  await db.put('good:3', 'c');
  assert.equal(db.get('good:3'), 'c');
  db.close();
  // A second reopen must be clean: the torn tail was truncated, not re-detected.
  db = Strata.open(dir);
  assert.equal(db.recovered.torn, false);
  assert.equal(db.get('good:3'), 'c');
  db.close();
});

test('crash without close loses nothing that was fsynced', async (t) => {
  const dir = tmpdir(t);
  const db = Strata.open(dir);
  await db.put('before', 'crash');
  db.close();
  // The child dies with exit code 9 on purpose; that is the crash.
  let crashError = null;
  try {
    execFileSync(process.execPath, [path.join(__dirname, '..', 'bin', 'crash-writer.mjs'), dir, '300'], {
      stdio: 'pipe',
    });
  } catch (err) {
    crashError = err;
  }
  assert.equal(crashError?.status, 9, 'crash-writer should exit with code 9');
  const recovered = Strata.open(dir);
  assert.equal(recovered.get('before'), 'crash');
  for (let i = 0; i < 300; i++) {
    assert.equal(recovered.get(`crash:${String(i).padStart(4, '0')}`), JSON.stringify({ i }));
  }
  recovered.close();
});

test('bloom filter: no false negatives, low false positive rate', async (t) => {
  const dir = tmpdir(t);
  const db = Strata.open(dir, { memtableEntries: 100 });
  for (let i = 0; i < 1000; i++) await db.put(`k:${String(i).padStart(4, '0')}`, 'v');
  await db.flush();
  await db.compact();
  const before = db.stats();
  let falsePositives = 0;
  for (let i = 0; i < 1000; i++) {
    if (db.get(`k:${String(i).padStart(4, '0')}z`) !== null) falsePositives++;
  }
  const after = db.stats();
  assert.equal(falsePositives, 0);
  // All 1,000 misses were decided without reading a block (a few may slip
  // through the filter, but the rate must stay in single digits percent).
  assert.ok(after.blocksRead - before.blocksRead < 100, `too many blocks read: ${after.blocksRead - before.blocksRead}`);
  db.close();
});

test('compaction drops tombstones and keeps snapshot-visible versions', async (t) => {
  const dir = tmpdir(t);
  const db = Strata.open(dir, { memtableEntries: 10 });
  await db.put('x', 'v1');
  await db.put('y', 'v1');
  const snap = db.snapshot();
  await db.put('x', 'v2');
  await db.del('y');
  await db.flush();
  await db.compact();
  assert.equal(db.get('x', snap), 'v1');
  assert.equal(db.get('y', snap), 'v1');
  assert.equal(db.get('x'), 'v2');
  assert.equal(db.get('y'), null);
  db.releaseSnapshot(snap);
  await db.compact();
  // With the snapshot gone, the old versions and the tombstone can go.
  assert.equal(db.get('x'), 'v2');
  assert.equal(db.get('y'), null);
  db.close();
});

test('bloom filter unit: zero false negatives on 10k keys', () => {
  const filter = new BloomFilter(10000);
  const keys = Array.from({ length: 10000 }, (_, i) => `key-${i}`);
  for (const key of keys) filter.add(key);
  for (const key of keys) assert.equal(filter.mightContain(key), true, `false negative on ${key}`);
  let fp = 0;
  for (let i = 0; i < 10000; i++) {
    if (filter.mightContain(`absent-${i}`)) fp++;
  }
  assert.ok(fp / 10000 < 0.02, `false positive rate too high: ${fp / 100}`);
});
