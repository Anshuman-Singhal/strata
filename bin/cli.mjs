// strata CLI: a tiny shell over the engine.
//   node bin/cli.mjs <dir> put <key> <value>
//   node bin/cli.mjs <dir> get <key>
//   node bin/cli.mjs <dir> del <key>
//   node bin/cli.mjs <dir> scan [prefix]
//   node bin/cli.mjs <dir> stats
//   node bin/cli.mjs <dir> compact

import { Strata } from '../src/lsm.mjs';

const [dir, cmd, ...args] = process.argv.slice(2);
if (!dir || !cmd) {
  console.log('usage: node bin/cli.mjs <dir> <put|get|del|scan|stats|compact> [args...]');
  process.exit(1);
}

const db = Strata.open(dir);
try {
  if (cmd === 'put') {
    const [key, value] = args;
    if (!key || value === undefined) throw new Error('put needs a key and a value');
    const seq = await db.put(key, value);
    console.log(`put ${key} (seq ${seq})`);
  } else if (cmd === 'get') {
    const [key] = args;
    const value = db.get(key);
    console.log(value === null ? '(not found)' : value);
  } else if (cmd === 'del') {
    const [key] = args;
    const seq = await db.del(key);
    console.log(`deleted ${key} (seq ${seq})`);
  } else if (cmd === 'scan') {
    const [prefix] = args;
    let n = 0;
    for (const row of db.scan(prefix ? { prefix } : {})) {
      console.log(`${row.key}\t${row.value}`);
      n++;
    }
    console.log(`(${n} rows)`);
  } else if (cmd === 'stats') {
    console.log(JSON.stringify(db.stats(), null, 2));
  } else if (cmd === 'compact') {
    const metas = await db.compact();
    console.log(`compacted into ${metas.length} table(s)`);
  } else {
    throw new Error(`unknown command: ${cmd}`);
  }
} finally {
  db.close();
}
