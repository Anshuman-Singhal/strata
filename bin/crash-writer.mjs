// Helper for the demo and tests: writes N records to a strata database,
// then dies abruptly (exit code 9) without closing anything. A correct
// WAL implementation recovers every record that was fsynced before the
// crash, which is all of them when sync is on.

import { Strata } from '../src/lsm.mjs';

const [dir, countArg] = process.argv.slice(2);
const count = Number(countArg ?? 100);
const db = Strata.open(dir, { memtableEntries: 250 });
for (let i = 0; i < count; i++) {
  await db.put(`crash:${String(i).padStart(4, '0')}`, JSON.stringify({ i }));
}
console.log(`crash-writer: wrote ${count} records, dying now`);
process.exit(9);
