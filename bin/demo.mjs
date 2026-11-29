// strata demo: a narrated run through every feature, with PASS/FAIL checks.
// Run with: npm run demo (or ./demo.sh)

import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { Strata } from '../src/lsm.mjs';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'strata-demo-'));
const results = [];

function check(name, ok) {
  results.push([name, ok]);
  console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}`);
}

console.log('strata demo');
console.log(`data dir: ${dir}\n`);

// 1. Writes.
let db = Strata.open(dir, { memtableEntries: 250, l0CompactionThreshold: 10 });
for (let i = 0; i < 1000; i++) {
  await db.put(`user:${String(i).padStart(4, '0')}`, JSON.stringify({ name: `User ${i}`, plan: i % 3 === 0 ? 'pro' : 'free' }));
}
console.log('wrote 1,000 user records (fsync on every write)');
check('1,000 writes landed', db.get('user:0420') !== null);

// 2. Point reads.
{
  const start = performance.now();
  let found = 0;
  for (let i = 0; i < 1000; i += 7) {
    if (db.get(`user:${String(i).padStart(4, '0')}`) !== null) found++;
  }
  console.log(`143 point reads in ${(performance.now() - start).toFixed(1)} ms`);
  check('point reads find every key', found === 143);
}

// 3. Snapshots: pin the past, overwrite, read both versions.
{
  const snap = db.snapshot();
  await db.put('user:0007', JSON.stringify({ name: 'User 7', plan: 'enterprise' }));
  await db.del('user:0008');
  const oldValue = db.get('user:0007', snap);
  const newValue = db.get('user:0007');
  check('snapshot sees the pre-overwrite value', oldValue !== null && JSON.parse(oldValue).plan === 'free');
  check('head sees the overwrite', newValue !== null && JSON.parse(newValue).plan === 'enterprise');
  check('snapshot still sees a key deleted after it', db.get('user:0008', snap) !== null);
  check('head sees the delete', db.get('user:0008') === null);
  db.releaseSnapshot(snap);
}

// 4. Flush and compaction.
{
  const beforeFlush = db.stats();
  await db.flush();
  const afterFlush = db.stats();
  await db.compact();
  const after = db.stats();
  console.log(
    `flush: ${beforeFlush.levels[0].tables} -> ${afterFlush.levels[0].tables} L0 table(s); ` +
      `after compaction: ${after.levels[0].tables} L0, ${after.levels[1].tables} L1 table(s)`,
  );
  let n = 0;
  for (const _row of db.scan({})) n++;
  check('compaction keeps every live key', n === 999);
  check('compaction drops the tombstone', db.get('user:0008') === null);
}

// 5. Bloom filter: look up 500 keys that were never written, but sort
//    inside the L1 key range, so the bloom filter is what saves the read.
{
  const before = db.stats();
  let found = 0;
  for (let i = 0; i < 500; i++) {
    if (db.get(`user:${String(i).padStart(4, '0')}x`) !== null) found++;
  }
  const after = db.stats();
  console.log(
    `500 missing-key lookups: ${after.bloomRejects - before.bloomRejects} rejected by bloom filter, ` +
      `${after.blocksRead - before.blocksRead} blocks read`,
  );
  check(
    'bloom filter rejects nearly all ghosts (a ~1% false positive rate is expected)',
    found === 0 && after.blocksRead - before.blocksRead < 25,
  );
}

// 6. Crash recovery: a child process writes 200 records, then dies
//    without closing anything (exit code 9, no cleanup).
db.close();
let crashError = null;
try {
  execFileSync(process.execPath, [path.join(__dirname, 'crash-writer.mjs'), dir, '200'], { stdio: 'inherit' });
} catch (err) {
  crashError = err;
}
if (crashError?.status !== 9) throw new Error('crash-writer should have died with exit code 9');
db = Strata.open(dir, { memtableEntries: 250, l0CompactionThreshold: 10 });
check('crash recovery: all 200 unclean writes survived', db.get('crash:0199') !== null);
check('crash recovery: pre-crash data intact', db.get('user:0420') !== null);
check('crash recovery: WAL replay reported clean', db.recovered.entries === 200 && db.recovered.torn === false);

// 7. Torn WAL tail: append garbage to the log, reopen, verify truncation.
db.close();
fs.appendFileSync(path.join(dir, 'wal.log'), Buffer.from('this is not a record, it is a torn tail'));
db = Strata.open(dir, { memtableEntries: 250, l0CompactionThreshold: 10 });
check('torn WAL tail detected and truncated', db.recovered.torn === true);
check('data before the torn tail survived', db.get('crash:0199') !== null && db.get('user:0420') !== null);
await db.put('user:9999', JSON.stringify({ name: 'User 9999', plan: 'pro' }));
check('writes work after torn-tail repair', db.get('user:9999') !== null);

// 8. Range scan.
{
  const rows = [...db.scan({ prefix: 'user:00', limit: 5 })];
  console.log(`scan prefix 'user:00' (first 5): ${rows.map((r) => r.key).join(', ')}`);
  check('range scan returns sorted keys in order', rows.length === 5 && rows[0].key === 'user:0000' && rows[4].key === 'user:0004');
}

console.log('\nfinal stats:');
console.log(JSON.stringify(db.stats(), null, 2));
db.close();
fs.rmSync(dir, { recursive: true, force: true });

const failed = results.filter(([, ok]) => !ok).length;
console.log(`\n${results.length - failed}/${results.length} checks passed`);
process.exit(failed === 0 ? 0 : 1);
