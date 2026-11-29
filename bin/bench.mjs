// strata benchmark: sequential writes, random point reads, and scans.
// Run with: npm run bench

import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { Strata } from '../src/lsm.mjs';

const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'strata-bench-'));
const N = 20000;
const db = Strata.open(dir, { memtableEntries: 2000 });

function report(label, ms, ops) {
  console.log(`${label.padEnd(28)} ${ms.toFixed(0).padStart(6)} ms  (${ops.toFixed(0)} ops/s)`);
}

console.log(`benchmarking strata with ${N.toLocaleString()} keys in ${dir}\n`);

// Sequential writes, fsync off (the crash-safe path is measured in the demo).
{
  const start = performance.now();
  for (let i = 0; i < N; i++) {
    await db.put(`user:${String(i).padStart(6, '0')}`, JSON.stringify({ name: `User ${i}`, score: i % 100 }), { sync: false });
  }
  const ms = performance.now() - start;
  report('sequential writes (no fsync)', ms, N / (ms / 1000));
}

// Random point reads, spread across memtable and SSTables.
{
  let seed = 42;
  const rand = () => {
    seed = (seed * 1664525 + 1013904223) >>> 0;
    return seed / 0x100000000;
  };
  const keys = Array.from({ length: N }, () => `user:${String(Math.floor(rand() * N)).padStart(6, '0')}`);
  const start = performance.now();
  let found = 0;
  for (const key of keys) if (db.get(key) !== null) found++;
  const ms = performance.now() - start;
  console.log(
    `${'random point reads'.padEnd(28)} ${ms.toFixed(0).padStart(6)} ms  (${(N / (ms / 1000)).toFixed(0)} ops/s, ${found} found)`,
  );
}

// Full scan.
{
  const start = performance.now();
  let n = 0;
  for (const _row of db.scan({})) n++;
  const ms = performance.now() - start;
  console.log(`${'full scan'.padEnd(28)} ${ms.toFixed(0).padStart(6)} ms  (${n.toLocaleString()} rows)`);
}

console.log('\nfinal stats:');
console.log(JSON.stringify(db.stats(), null, 2));
db.close();
fs.rmSync(dir, { recursive: true, force: true });
